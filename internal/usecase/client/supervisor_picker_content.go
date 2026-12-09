package client

import (
	"context"
	"errors"
	"time"

	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
	pickerusecase "bnema.dev/vev/internal/usecase/picker"
)

// Picker content search.
//
// The Content tab searches the scrollback of the local live sessions. The
// picker reports one request per distinct query; the supervisor waits until
// typing pauses, then asks the local daemon with one read-only control
// command. A newer query cancels the running one, so at most one search is in
// flight and only the newest answer is shown.

// pickerContentDebounce is how long typing must pause before a search runs.
const pickerContentDebounce = 150 * time.Millisecond

var (
	errPickerContentUnavailable  = errors.New("search unavailable: no local daemon")
	errPickerContentFailed       = errors.New("search failed")
	errPickerContentTooManyWords = errors.New("too many words to search")
	errPickerContentUnsupported  = errors.New("restart the daemon to search scrollback")
)

// pickerContentHost is the optional content seam of the real picker.
type pickerContentHost interface {
	ContentRequest() (pickerusecase.ContentRequest, bool)
	ApplyContent(generation uint64, result catalogue.ContentSearchResult, err error) bool
	LocalRoute() (BrokerOperationRoute, bool)
}

// pickerContentAnswer is one settled search.
type pickerContentAnswer struct {
	generation uint64
	result     catalogue.ContentSearchResult
	err        error
}

// pickerContent owns the debounce timer and the one running search. It is
// only touched from the supervisor's run goroutine.
type pickerContent struct {
	timer   ports.Timer
	pending pickerusecase.ContentRequest
	armed   bool
	cancel  context.CancelFunc
	done    chan pickerContentAnswer
	running bool
}

// wake fires when the debounce elapsed.
func (c *pickerContent) wake() <-chan time.Time {
	if c == nil || !c.armed || c.timer == nil {
		return nil
	}
	return c.timer.C()
}

// answers is the settled-search wake, nil while no search runs.
func (c *pickerContent) answers() <-chan pickerContentAnswer {
	if c == nil || !c.running {
		return nil
	}
	return c.done
}

// pollPickerContent arms the debounce for a new content request.
func (s *Supervisor) pollPickerContent() {
	host, ok := s.cfg.Picker.(pickerContentHost)
	if !ok {
		return
	}
	request, ok := host.ContentRequest()
	if !ok {
		return
	}
	c := &s.picker.content
	if request.Retire() {
		// The query no longer asks for a search: drop the pending one and
		// stop the running one rather than scanning for nobody.
		s.retirePickerContent()
		return
	}
	c.pending = request
	if c.timer == nil {
		c.timer = s.cfg.Clock.NewTimer(pickerContentDebounce)
	} else {
		stopSupervisorTimer(c.timer)
		c.timer.Reset(pickerContentDebounce)
	}
	c.armed = true
}

// startPickerContent runs the debounced request, cancelling a running one.
func (s *Supervisor) startPickerContent(service ports.BrokerNavigator) {
	c := &s.picker.content
	c.armed = false
	host, ok := s.cfg.Picker.(pickerContentHost)
	if !ok || supervisorNil(service) {
		return
	}
	route, ok := host.LocalRoute()
	if !ok {
		host.ApplyContent(c.pending.Generation, catalogue.ContentSearchResult{}, errPickerContentUnavailable)
		s.renderCurrent()
		return
	}
	operations, err := NewBrokerOperations(service, s.cfg.Clock)
	if err != nil {
		host.ApplyContent(c.pending.Generation, catalogue.ContentSearchResult{}, errPickerContentUnavailable)
		s.renderCurrent()
		return
	}
	s.cancelPickerContent()
	if c.done == nil {
		c.done = make(chan pickerContentAnswer, 1)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel, c.running = cancel, true
	request, done := c.pending, c.done
	go func() {
		answer := pickerContentAnswer{generation: request.Generation}
		result, err := operations.Query(ctx, route, catalogue.ContentSearchSlug, []string{request.Query})
		switch {
		case err != nil:
			answer.err = err
		case result.Outcome != protocol.CommandSucceeded:
			answer.err = pickerContentFailure(result.Code)
		default:
			answer.result, answer.err = catalogue.ParseContentSearchResult(result.Output)
		}
		done <- answer
	}()
}

// pickerContentFailure names a failed search by its command error code.
func pickerContentFailure(code uint16) error {
	switch code {
	case protocol.ErrInvalidCommandArgs:
		return errPickerContentTooManyWords
	case protocol.ErrUnknownCommand:
		// A daemon older than this client does not know the command.
		return errPickerContentUnsupported
	default:
		return errPickerContentFailed
	}
}

// finishPickerContent shows one settled search.
func (s *Supervisor) finishPickerContent(answer pickerContentAnswer) {
	c := &s.picker.content
	c.running = false
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	if host, ok := s.cfg.Picker.(pickerContentHost); ok && host.ApplyContent(answer.generation, answer.result, answer.err) {
		s.renderCurrent()
	}
}

// cancelPickerContent cancels and joins a running search; its answer is
// dropped.
func (s *Supervisor) cancelPickerContent() {
	c := &s.picker.content
	if !c.running {
		return
	}
	c.cancel()
	<-c.done
	c.running, c.cancel = false, nil
}

// retirePickerContent stops the debounce and any running search before the
// borrowed service closes.
func (s *Supervisor) retirePickerContent() {
	c := &s.picker.content
	if c.timer != nil {
		stopSupervisorTimer(c.timer)
	}
	c.armed = false
	s.cancelPickerContent()
}
