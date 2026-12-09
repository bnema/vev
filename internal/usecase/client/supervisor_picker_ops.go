package client

import (
	"context"
	"errors"
	"sync"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
)

// Picker operations.
//
// Deleting (`x`, confirmed with `y`) and renaming (`r`) a local session row
// run through the broker operations seam: one independent, bounded control
// stream to the owning daemon, never the attachment stream. A live session is
// torn down; a stopped session's history record is deleted by the same typed
// Kill, which the daemon routes to its stopped-session purge. A rename sends
// the rename-session control command targeted at the session's current name.
// Each operation runs off the supervisor's run goroutine so the picker keeps
// rendering; its typed outcome comes back as one notice and a catalogue
// reconcile. An unknown outcome is reported and never replayed.

// pickerKillResolver is the optional kill resolution of the real picker.
type pickerKillResolver interface {
	ResolveKill(key string) (pickerKillTarget, error)
}

// pickerRenameHost is the optional rename seam of the real picker.
type pickerRenameHost interface {
	TakeRename() (pickerRename, bool)
	ResolveRename(key, to string) (pickerRenameTarget, error)
}

// pickerCurrentHost is the optional cursor seam of the real picker.
type pickerCurrentHost interface {
	SetCurrent(pickerCurrent)
}

// pickerOpKind is what one picker operation does.
type pickerOpKind uint8

const (
	pickerOpKill pickerOpKind = iota + 1
	pickerOpRename
)

// pickerOpOutcome is one settled operation.
type pickerOpOutcome struct {
	kind    pickerOpKind
	kill    pickerKillTarget
	rename  pickerRenameTarget
	killRes protocol.KillResult
	command protocol.CommandResult
	err     error
}

// pickerKills owns at most one in-flight picker operation. It is only touched
// from the supervisor's run goroutine; the worker goroutine only sends on
// done.
type pickerKills struct {
	running bool
	done    chan pickerOpOutcome
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// results is the settled-operation wake, nil while no operation runs.
func (k *pickerKills) results() <-chan pickerOpOutcome {
	if k == nil || !k.running {
		return nil
	}
	return k.done
}

// setPickerCurrent names the attachment the picker is presented over.
func (s *Supervisor) setPickerCurrent(current pickerCurrent) {
	if host, ok := s.cfg.Picker.(pickerCurrentHost); ok {
		host.SetCurrent(current)
	}
}

// startPickerOp runs one operation off the run goroutine. A second operation
// while one runs is refused rather than queued.
func (s *Supervisor) startPickerOp(service ports.BrokerNavigator, refused string, run func(context.Context, *BrokerOperations) pickerOpOutcome) {
	if supervisorNil(service) {
		return
	}
	if s.picker.kills.running {
		s.notifyPicker(pickerKillRefused("an operation is already in progress"))
		return
	}
	operations, err := NewBrokerOperations(service, s.cfg.Clock)
	if err != nil {
		s.notifyPicker(pickerKillRefused(refused + ": broker unavailable"))
		return
	}
	if s.picker.kills.done == nil {
		s.picker.kills.done = make(chan pickerOpOutcome, 1)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.picker.kills.running = true
	s.picker.kills.cancel = cancel
	s.picker.kills.wg.Add(1)
	go func() {
		defer s.picker.kills.wg.Done()
		s.picker.kills.done <- run(ctx, operations)
	}()
}

// startPickerKill resolves one kill key against the latest catalogue and runs
// the kill. A refusal is already a picker notice.
func (s *Supervisor) startPickerKill(service ports.BrokerNavigator, key string) {
	resolver, ok := s.cfg.Picker.(pickerKillResolver)
	if !ok || key == "" {
		return
	}
	target, err := resolver.ResolveKill(key)
	if err != nil {
		return
	}
	s.startPickerOp(service, "couldn't kill "+target.name, func(ctx context.Context, operations *BrokerOperations) pickerOpOutcome {
		result, err := operations.Kill(ctx, target.route, target.name)
		return pickerOpOutcome{kind: pickerOpKill, kill: target, killRes: result, err: err}
	})
}

// startPickerRename takes a confirmed rename, resolves it against the latest
// catalogue, and runs it.
func (s *Supervisor) startPickerRename(service ports.BrokerNavigator) {
	host, ok := s.cfg.Picker.(pickerRenameHost)
	if !ok {
		return
	}
	rename, ok := host.TakeRename()
	if !ok {
		return
	}
	target, err := host.ResolveRename(rename.key, rename.name)
	if err != nil {
		return
	}
	s.startPickerOp(service, "couldn't rename "+target.name, func(ctx context.Context, operations *BrokerOperations) pickerOpOutcome {
		result, err := operations.Command(ctx, target.route, protocol.CommandRequest{
			Version: protocol.Version, Slug: "rename-session", Args: []string{target.to}, TargetSession: target.name,
		})
		return pickerOpOutcome{kind: pickerOpRename, rename: target, command: result, err: err}
	})
}

// finishPickerKill reports one settled operation and asks the broker to
// re-observe the local daemon, so the change reaches the catalogue promptly.
func (s *Supervisor) finishPickerKill(service ports.BrokerNavigator, outcome pickerOpOutcome) {
	s.settlePickerKillQuiet(service, outcome)
	s.renderCurrent()
}

// settlePickerKillQuiet records one settled operation without repainting, for
// a caller that may not own the terminal.
func (s *Supervisor) settlePickerKillQuiet(service ports.BrokerNavigator, outcome pickerOpOutcome) {
	s.settlePickerKill()
	s.notifyPicker(pickerOpNotice(outcome))
	if !supervisorNil(service) {
		service.RequestReconcile("")
	}
}

// retirePickerKill cancels and joins an in-flight operation before its
// borrowed service closes. Its outcome is still reported, never replayed.
func (s *Supervisor) retirePickerKill() {
	if !s.picker.kills.running {
		return
	}
	s.picker.kills.cancel()
	s.picker.kills.wg.Wait()
	outcome := <-s.picker.kills.done
	s.settlePickerKill()
	s.notifyPicker(pickerOpNotice(outcome))
}

func (s *Supervisor) settlePickerKill() {
	if s.picker.kills.cancel != nil {
		s.picker.kills.cancel()
	}
	s.picker.kills.running = false
	s.picker.kills.cancel = nil
}

// pickerKillRefused is an operation that was never sent.
func pickerKillRefused(message string) domain.Notification {
	return domain.Notification{Code: domain.NoticeSessionKill, Severity: domain.NoticeWarn, Message: message}
}

// pickerOpNotice renders one typed operation outcome.
func pickerOpNotice(outcome pickerOpOutcome) domain.Notification {
	if outcome.kind == pickerOpRename {
		return pickerRenameNotice(outcome)
	}
	sev := domain.NoticeError
	if outcome.err == nil && outcome.killRes.Outcome == protocol.KillSucceeded {
		sev = domain.NoticeInfo
	}
	// Each target is its own subject, so kills in a row stack instead of
	// replacing each other.
	return domain.Notification{Code: domain.NoticeSessionKill, Severity: sev, Message: pickerKillText(outcome), Scope: outcome.kill.name}
}

func pickerKillText(outcome pickerOpOutcome) string {
	name := outcome.kill.name
	verb, done := "kill", "killed session "
	if outcome.kill.stopped {
		verb, done = "delete stopped session", "deleted stopped session "
	}
	if outcome.err != nil {
		if errors.Is(outcome.err, ErrBrokerOperationNotSent) {
			return "couldn't " + verb + " " + name + ": not sent"
		}
		return "couldn't " + verb + " " + name
	}
	switch outcome.killRes.Outcome {
	case protocol.KillSucceeded:
		return done + name
	case protocol.KillFailed:
		if outcome.killRes.Text != "" {
			return "couldn't " + verb + " " + name + ": " + outcome.killRes.Text
		}
		return "couldn't " + verb + " " + name
	default:
		// The request may have reached the daemon: never retried.
		return verb + " " + name + ": outcome unknown"
	}
}

// pickerRenameNotice renders one typed rename outcome.
func pickerRenameNotice(outcome pickerOpOutcome) domain.Notification {
	from, to := outcome.rename.name, outcome.rename.to
	n := domain.Notification{Code: domain.NoticeUser, Severity: domain.NoticeError, Scope: from}
	switch {
	case outcome.err != nil && errors.Is(outcome.err, ErrBrokerOperationNotSent):
		n.Message = "couldn't rename " + from + ": not sent"
	case outcome.err != nil:
		n.Message = "couldn't rename " + from
	case outcome.command.Outcome == protocol.CommandSucceeded:
		n.Severity = domain.NoticeInfo
		n.Message = "renamed " + from + " to " + to
	case outcome.command.Outcome == protocol.CommandFailed && outcome.command.Text != "":
		n.Message = "couldn't rename " + from + ": " + outcome.command.Text
	case outcome.command.Outcome == protocol.CommandFailed:
		n.Message = "couldn't rename " + from
	default:
		n.Message = "rename " + from + ": outcome unknown"
	}
	return n
}
