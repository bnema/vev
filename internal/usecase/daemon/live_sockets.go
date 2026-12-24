package daemon

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
)

// Running programs cannot be handed a new environment, so panes receive a
// stable per-session address for the sockets that follow the attaching client,
// and each attach repoints it. session.env keeps the raw client values; the
// addresses replace them only in the environments the daemon hands out.
// Each attach also publishes the session-bound variables to a file, which the
// prompt hook vev installs in fish shells rereads.

// liveState is what a session currently hands out to follow later attaches. An
// empty address leaves the raw value in place; an empty fishHook installs none.
type liveState struct {
	wayland  string
	sshAgent string
	fishHook string
	// deadWayland and deadAgent are client values that are live addresses
	// leading nowhere. They are never handed out.
	deadWayland string
	deadAgent   string
}

// usable returns a copy of the raw environment env without its dead values.
func (a liveState) usable(env []string) []string {
	out := copyEnvironment(env)
	for key, dead := range map[string]string{"WAYLAND_DISPLAY": a.deadWayland, "SSH_AUTH_SOCK": a.deadAgent} {
		if value, _ := lookupEnvironment(env, key); dead != "" && value == dead {
			out = setEnvironment(out, key, nil)
		}
	}
	return out
}

// WithLiveSockets gives panes stable per-session addresses for the Wayland and
// SSH agent sockets.
func WithLiveSockets(sockets ports.LiveSockets) Option {
	return func(d *Daemon) { d.liveSockets = sockets }
}

// apply returns a copy of the raw environment env with the stable addresses
// substituted. It rechecks env, which may be newer than the addresses, and
// drops a hook baseline inherited from an outer pane.
func (a liveState) apply(env []string) []string {
	out := setEnvironment(a.usable(env), ports.ShellEnvironmentVariable, nil)
	wayland, _ := lookupEnvironment(env, "WAYLAND_DISPLAY")
	sessionType, _ := lookupEnvironment(env, "XDG_SESSION_TYPE")
	if a.wayland != "" && (wayland != "" || sessionType != "x11") {
		out = setEnvironment(out, "WAYLAND_DISPLAY", &a.wayland)
	}
	if agent, _ := lookupEnvironment(env, "SSH_AUTH_SOCK"); a.sshAgent != "" && agent != "" {
		out = setEnvironment(out, "SSH_AUTH_SOCK", &a.sshAgent)
	}
	return out
}

// paneEnvironmentLocked returns the environment for a PTY child or script of s.
// The caller holds s.mu.
func (s *session) paneEnvironmentLocked() []string {
	return s.live.apply(s.env)
}

// shellEnvironment renders the session-bound variables set in env, one
// KEY=value line each. A value holding a newline cannot be carried and is
// skipped.
func shellEnvironment(env []string) string {
	var out strings.Builder
	for _, key := range sessionBoundEnvironment {
		if value, ok := lookupEnvironment(env, key); ok && !strings.Contains(value, "\n") {
			out.WriteString(key + "=" + value + "\n")
		}
	}
	return out.String()
}

// paneLaunch resolves the interactive shell of one pane and its child
// environment. env already carries live's addresses. A fish shell also gets the
// prompt hook and the values it is launched with.
func (d *Daemon) paneLaunch(env []string, live liveState, name, tabStableID, paneStableID string) (shellLaunchSpec, []string) {
	launch := d.shellLaunch(env)
	childEnv := childEnvFrom(env, name, tabStableID, paneStableID)
	if live.fishHook == "" || d.shellOverride || filepath.Base(launch.command) != "fish" {
		return launch, childEnv
	}
	launch.args = append(slices.Clone(launch.args), "-C", live.fishHook)
	baseline := shellEnvironment(childEnv)
	return launch, setEnvironment(childEnv, ports.ShellEnvironmentVariable, &baseline)
}

// publishLive repoints one session's addresses and publishes its environment
// file to match env. It does filesystem I/O; a failure is logged and leaves the
// raw value in use, or the hook out of new shells.
func (d *Daemon) publishLive(id domain.IncarnationID, env []string) liveState {
	if d.liveSockets == nil || id == (domain.IncarnationID{}) {
		return liveState{}
	}
	live := d.linkLiveSockets(id, env)
	if err := d.liveSockets.PublishEnvironment(id, []byte(shellEnvironment(live.apply(env)))); err != nil {
		d.log.Warn("publishing session environment failed", "err", err)
	} else if command, ok := d.liveSockets.FishHook(id); ok {
		live.fishHook = command
	}
	return live
}

func (d *Daemon) linkLiveSockets(id domain.IncarnationID, env []string) liveState {
	runtimeDir, _ := lookupEnvironment(env, "XDG_RUNTIME_DIR")
	link := func(socket ports.LiveSocket, value string) (address string, dead bool) {
		address, err := d.liveSockets.Link(id, socket, runtimeDir, value)
		if err != nil {
			d.log.Warn("linking live socket failed", "err", err, "target", value)
			return "", errors.Is(err, ports.ErrDeadLiveAddress)
		}
		return address, false
	}
	unlink := func(socket ports.LiveSocket) {
		if err := d.liveSockets.Unlink(id, socket); err != nil {
			d.log.Warn("removing live socket failed", "err", err)
		}
	}

	var live liveState
	wayland, _ := lookupEnvironment(env, "WAYLAND_DISPLAY")
	sessionType, _ := lookupEnvironment(env, "XDG_SESSION_TYPE")
	if wayland != "" {
		address, dead := link(ports.LiveSocketWayland, wayland)
		live.wayland = address
		if dead {
			// Discover a desktop instead; the display group is already replaced.
			live.deadWayland, wayland = wayland, ""
		}
	}
	switch {
	case wayland != "":
	case sessionType == "x11":
		unlink(ports.LiveSocketWayland)
	default:
		// A session started without a display (over SSH) reaches the desktop
		// already running on this host.
		path, found, err := d.liveSockets.DiscoverWayland(runtimeDir)
		if err != nil {
			d.log.Warn("discovering wayland socket failed", "err", err)
		} else if found {
			live.wayland, _ = link(ports.LiveSocketWayland, path)
		}
	}
	agent, _ := lookupEnvironment(env, "SSH_AUTH_SOCK")
	if agent != "" {
		address, dead := link(ports.LiveSocketSSHAgent, agent)
		live.sshAgent = address
		if dead {
			live.deadAgent = agent
		}
	}
	if live.sshAgent == "" {
		unlink(ports.LiveSocketSSHAgent)
	}
	return live
}

// syncLiveSockets republishes sess's live state after its environment may have
// changed. It reads the environment under liveMu, so of concurrent attaches the
// last adopted environment wins. The caller holds no architecture lock.
func (d *Daemon) syncLiveSockets(sess *session) {
	if d.liveSockets == nil || sess == nil {
		return
	}
	sess.liveMu.Lock()
	defer sess.liveMu.Unlock()
	sess.mu.Lock()
	id, env := sess.incarnation, sess.env
	sess.mu.Unlock()
	live := d.publishLive(id, env)
	sess.mu.Lock()
	sess.live = live
	sess.mu.Unlock()
}
