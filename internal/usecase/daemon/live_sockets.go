package daemon

import (
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
)

// Running programs cannot be handed a new environment, so panes receive a
// stable per-session address for the sockets that follow the attaching client,
// and each attach repoints it. session.env keeps the raw client values; the
// addresses replace them only in the environments the daemon hands out.

// liveAddresses are the stable addresses a session currently hands out. An
// empty address leaves the raw value in place.
type liveAddresses struct {
	wayland  string
	sshAgent string
}

// WithLiveSockets gives panes stable per-session addresses for the Wayland and
// SSH agent sockets.
func WithLiveSockets(sockets ports.LiveSockets) Option {
	return func(d *Daemon) { d.liveSockets = sockets }
}

// apply returns a copy of the raw environment env with the stable addresses
// substituted. It rechecks env, which may be newer than the addresses.
func (a liveAddresses) apply(env []string) []string {
	out := copyEnvironment(env)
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

// linkLiveSockets repoints one session's addresses to match env. It does
// filesystem I/O; a failure is logged and leaves the raw value in use.
func (d *Daemon) linkLiveSockets(id domain.IncarnationID, env []string) liveAddresses {
	if d.liveSockets == nil || id == (domain.IncarnationID{}) {
		return liveAddresses{}
	}
	runtimeDir, _ := lookupEnvironment(env, "XDG_RUNTIME_DIR")
	link := func(socket ports.LiveSocket, value string) string {
		address, err := d.liveSockets.Link(id, socket, runtimeDir, value)
		if err != nil {
			d.log.Warn("linking live socket failed", "err", err, "target", value)
			return ""
		}
		return address
	}
	unlink := func(socket ports.LiveSocket) {
		if err := d.liveSockets.Unlink(id, socket); err != nil {
			d.log.Warn("removing live socket failed", "err", err)
		}
	}

	var live liveAddresses
	wayland, _ := lookupEnvironment(env, "WAYLAND_DISPLAY")
	sessionType, _ := lookupEnvironment(env, "XDG_SESSION_TYPE")
	switch {
	case wayland != "":
		live.wayland = link(ports.LiveSocketWayland, wayland)
	case sessionType == "x11":
		unlink(ports.LiveSocketWayland)
	default:
		// A session started without a display (over SSH) reaches the desktop
		// already running on this host.
		path, found, err := d.liveSockets.DiscoverWayland(runtimeDir)
		if err != nil {
			d.log.Warn("discovering wayland socket failed", "err", err)
		} else if found {
			live.wayland = link(ports.LiveSocketWayland, path)
		}
	}
	if agent, _ := lookupEnvironment(env, "SSH_AUTH_SOCK"); agent != "" {
		live.sshAgent = link(ports.LiveSocketSSHAgent, agent)
	} else {
		unlink(ports.LiveSocketSSHAgent)
	}
	return live
}

// syncLiveSockets repoints sess's addresses after its environment may have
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
	live := d.linkLiveSockets(id, env)
	sess.mu.Lock()
	sess.live = live
	sess.mu.Unlock()
}
