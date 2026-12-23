package domain

import "fmt"

// AgentActivity is the agent CLI activity shown for a tab, in ascending
// display priority. Its text form is a closed set of lowercase names; the
// zero value has the empty text and is omitted from JSON with omitempty.
type AgentActivity uint8

const (
	// AgentActivityNone means there is no activity to show.
	AgentActivityNone AgentActivity = iota
	AgentActivityWorking
	AgentActivityDone
	AgentActivityBlocked
)

// Valid reports whether a is a known activity.
func (a AgentActivity) Valid() bool { return a <= AgentActivityBlocked }

// String returns the lowercase activity name.
func (a AgentActivity) String() string {
	switch a {
	case AgentActivityNone:
		return "none"
	case AgentActivityWorking:
		return "working"
	case AgentActivityDone:
		return "done"
	case AgentActivityBlocked:
		return "blocked"
	default:
		return "invalid"
	}
}

// MarshalText implements encoding.TextMarshaler.
func (a AgentActivity) MarshalText() ([]byte, error) {
	if !a.Valid() {
		return nil, fmt.Errorf("domain: invalid agent activity %d", uint8(a))
	}
	if a == AgentActivityNone {
		return []byte{}, nil
	}
	return []byte(a.String()), nil
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (a *AgentActivity) UnmarshalText(text []byte) error {
	switch string(text) {
	case "":
		*a = AgentActivityNone
	case "working":
		*a = AgentActivityWorking
	case "done":
		*a = AgentActivityDone
	case "blocked":
		*a = AgentActivityBlocked
	default:
		return fmt.Errorf("domain: unknown agent activity %q", text)
	}
	return nil
}

// MaxAgentActivity returns the activity with the higher display priority.
func MaxAgentActivity(a, b AgentActivity) AgentActivity { return max(a, b) }
