package daemon

import "bnema.dev/vev/internal/domain"

// recentRouteKind identifies the origin represented by a presentation value.
// It is intentionally daemon-local in this layer; ports route kinds are
// projected into this render-only value at the daemon boundary.
type recentRouteKind uint8

const (
	recentRouteLocal recentRouteKind = iota
	recentRouteRemote
)

// recentRoutePresentation is the compact immutable value shared by snapshot
// projection and formatting. It contains only display data; it never carries
// session ownership, selection identity, transport capabilities, credentials,
// or attach targets.
type recentRoutePresentation struct {
	name      string
	hostLabel string
	kind      recentRouteKind
	ephemeral bool
	attention bool
	// lifecycle is the route's session lifecycle, used only to look up the
	// session's agent activity.
	lifecycle domain.SessionLifecycleID
	// agent is the activity the route entry reported for the session.
	agent domain.AgentActivity
}

// recentRouteDisplay is a formatted, render-ready copy of a presentation. The
// source value is never mutated while duplicate names are qualified.
type recentRouteDisplay struct {
	marked    bool
	markColor domain.MarkColor
	name      string
	kind      recentRouteKind
	ephemeral bool
	attention bool
	lifecycle domain.SessionLifecycleID
	agent     domain.AgentActivity
	// activity is the session's agent cell, resolved at bar composition.
	activity statusActivity
}

// formatRecentRoutePresentations is the single label formatter used by the
// normal MRU bar and ranked recent-session palette rendering. It returns an
// owned slice so callers can retain the result without consulting live state.
func formatRecentRoutePresentations(entries []recentRoutePresentation) []recentRouteDisplay {
	if entries == nil {
		return nil
	}
	out := make([]recentRouteDisplay, len(entries))
	for i, entry := range entries {
		out[i] = recentRouteDisplay{
			name:      formatRecentRouteName(entry),
			kind:      entry.kind,
			ephemeral: entry.ephemeral,
			attention: entry.attention,
			lifecycle: entry.lifecycle,
			agent:     entry.agent,
		}
	}
	return out
}

func formatRecentRouteName(entry recentRoutePresentation) string {
	name := entry.name
	if entry.ephemeral {
		name += "*"
	}
	if entry.kind != recentRouteRemote {
		return name
	}

	host := entry.hostLabel
	if host == "" {
		host = "remote"
	}
	return domain.RemoteSessionDisplay(name, host)
}
