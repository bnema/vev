package domain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAgentActivityText(t *testing.T) {
	tests := []struct {
		name     string
		activity AgentActivity
		text     string
		label    string
	}{
		{name: "none", activity: AgentActivityNone, text: "", label: "none"},
		{name: "working", activity: AgentActivityWorking, text: "working", label: "working"},
		{name: "done", activity: AgentActivityDone, text: "done", label: "done"},
		{name: "blocked", activity: AgentActivityBlocked, text: "blocked", label: "blocked"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.True(t, tt.activity.Valid())
			require.Equal(t, tt.label, tt.activity.String())
			text, err := tt.activity.MarshalText()
			require.NoError(t, err)
			require.Equal(t, tt.text, string(text))
			got := AgentActivity(99)
			require.NoError(t, got.UnmarshalText(text))
			require.Equal(t, tt.activity, got)
		})
	}
}

func TestAgentActivityRejectsUnknown(t *testing.T) {
	for _, text := range []string{"none", "idle", "Working", "done ", "invalid"} {
		t.Run(text, func(t *testing.T) {
			var got AgentActivity
			require.Error(t, got.UnmarshalText([]byte(text)))
			require.Equal(t, AgentActivityNone, got)
		})
	}
	invalid := AgentActivityBlocked + 1
	require.False(t, invalid.Valid())
	_, err := invalid.MarshalText()
	require.Error(t, err)
}

func TestMaxAgentActivity(t *testing.T) {
	tests := []struct {
		name       string
		a, b, want AgentActivity
	}{
		{name: "none and working", a: AgentActivityNone, b: AgentActivityWorking, want: AgentActivityWorking},
		{name: "working and done", a: AgentActivityWorking, b: AgentActivityDone, want: AgentActivityDone},
		{name: "done and blocked", a: AgentActivityDone, b: AgentActivityBlocked, want: AgentActivityBlocked},
		{name: "equal", a: AgentActivityDone, b: AgentActivityDone, want: AgentActivityDone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, MaxAgentActivity(tt.a, tt.b))
			require.Equal(t, tt.want, MaxAgentActivity(tt.b, tt.a))
		})
	}
}
