package catalogue

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"github.com/stretchr/testify/require"
)

func TestRemoteCatalogStateContract(t *testing.T) {
	require.Equal(t, uint16(4), RemoteCatalogSchemaVersion)

	for _, state := range []RemoteCatalogSessionState{RemoteCatalogSessionUp, RemoteCatalogSessionDown, RemoteCatalogSessionBroken} {
		t.Run(string(state), func(t *testing.T) {
			err := ValidateRemoteCatalog(RemoteCatalog{
				ProtocolVersion: protocol.Version,
				SchemaVersion:   RemoteCatalogSchemaVersion,
				Sessions: []RemoteCatalogSession{{
					LifecycleID: [16]byte{1}, Name: "work", State: state,
					Tabs: []RemoteCatalogTab{{ID: "tab-1"}},
				}},
			})
			require.NoError(t, err)
		})
	}

	err := ValidateRemoteCatalog(RemoteCatalog{
		ProtocolVersion: protocol.Version,
		SchemaVersion:   RemoteCatalogSchemaVersion,
		Sessions: []RemoteCatalogSession{{
			LifecycleID: [16]byte{1}, Name: "work", State: RemoteCatalogSessionState("running"),
			Tabs: []RemoteCatalogTab{{ID: "tab-1"}},
		}},
	})
	require.ErrorIs(t, err, ErrRemoteCatalogUnknownState)

	err = ValidateRemoteCatalog(RemoteCatalog{ProtocolVersion: protocol.Version, Sessions: []RemoteCatalogSession{}})
	var mismatch *RemoteCatalogVersionMismatchError
	require.ErrorAs(t, err, &mismatch)
	require.Equal(t, "catalog", mismatch.Kind)
	require.Equal(t, RemoteCatalogSchemaVersion, mismatch.Want)
}

func TestValidateRemoteCatalogRejectsTerminalUnsafeText(t *testing.T) {
	for _, tt := range []struct{ name, value string }{
		{name: "bidi override", value: "\u202eoverride"},
		{name: "line separator", value: "\u2028line separator"},
		{name: "paragraph separator", value: "\u2029paragraph separator"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateRemoteCatalog(RemoteCatalog{
				ProtocolVersion: protocol.Version,
				SchemaVersion:   RemoteCatalogSchemaVersion,
				Sessions: []RemoteCatalogSession{{
					LifecycleID: [16]byte{1}, Name: "work", State: RemoteCatalogSessionUp,
					Tabs: []RemoteCatalogTab{{ID: "tab-1", Detail: tt.value}},
				}},
			})
			require.ErrorIs(t, err, ErrInvalidRemoteCatalog)
		})
	}
}

func TestValidateRemoteCatalogCacheEntriesRejectsTerminalUnsafeHost(t *testing.T) {
	err := ValidateRemoteCatalogCacheEntries([]RemoteCatalogCacheEntry{{
		Host: "host\u202eoverride", FetchedAt: time.Unix(1, 0), Sessions: []RemoteCatalogSession{},
	}})
	require.ErrorIs(t, err, ErrInvalidRemoteCatalog)
}

func TestValidateRemoteCatalogRejectsOversizedEncodedJSON(t *testing.T) {
	sessions := make([]RemoteCatalogSession, 4)
	for sessionIndex := range sessions {
		tabs := make([]RemoteCatalogTab, 100)
		for tabIndex := range tabs {
			tabs[tabIndex] = RemoteCatalogTab{
				ID:     fmt.Sprintf("tab-%d-%d", sessionIndex, tabIndex),
				Index:  uint16(tabIndex),
				Detail: strings.Repeat("<", RemoteCatalogMaxDetailBytes),
			}
		}
		sessions[sessionIndex] = RemoteCatalogSession{
			LifecycleID: [16]byte{byte(sessionIndex + 1)},
			Name:        fmt.Sprintf("work-%d", sessionIndex),
			State:       RemoteCatalogSessionUp,
			Tabs:        tabs,
		}
	}
	catalog := RemoteCatalog{
		ProtocolVersion: protocol.Version,
		SchemaVersion:   RemoteCatalogSchemaVersion,
		Sessions:        sessions,
	}
	encoded, err := json.Marshal(catalog)
	require.NoError(t, err)
	require.Greater(t, len(encoded)+1, RemoteCatalogMaxCatalogBytes)
	require.ErrorIs(t, ValidateRemoteCatalog(catalog), ErrRemoteCatalogTooLarge)
}

func TestValidateRemoteCatalogRejectsDuplicateSessionNames(t *testing.T) {
	err := ValidateRemoteCatalog(RemoteCatalog{
		ProtocolVersion: protocol.Version,
		SchemaVersion:   RemoteCatalogSchemaVersion,
		Sessions: []RemoteCatalogSession{
			{LifecycleID: [16]byte{1}, Name: "work", State: RemoteCatalogSessionUp, Tabs: []RemoteCatalogTab{}},
			{LifecycleID: [16]byte{2}, Name: "work", State: RemoteCatalogSessionDown, Tabs: []RemoteCatalogTab{}},
		},
	})
	require.ErrorIs(t, err, ErrInvalidRemoteCatalog)
	require.ErrorContains(t, err, "duplicate session name")
}

func TestRemoteCatalogTabAgent(t *testing.T) {
	tests := []struct {
		name    string
		agent   domain.AgentActivity
		json    string
		wantErr error
	}{
		{name: "none is omitted", agent: domain.AgentActivityNone, json: `{"id":"tab-1","index":0,"name":""}`},
		{name: "working", agent: domain.AgentActivityWorking, json: `{"id":"tab-1","index":0,"name":"","agent":"working"}`},
		{name: "done", agent: domain.AgentActivityDone, json: `{"id":"tab-1","index":0,"name":"","agent":"done"}`},
		{name: "blocked", agent: domain.AgentActivityBlocked, json: `{"id":"tab-1","index":0,"name":"","agent":"blocked"}`},
		{name: "invalid", agent: domain.AgentActivityBlocked + 1, wantErr: ErrInvalidRemoteCatalog},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tab := RemoteCatalogTab{ID: "tab-1", Agent: tt.agent}
			err := ValidateRemoteCatalog(RemoteCatalog{
				ProtocolVersion: protocol.Version,
				SchemaVersion:   RemoteCatalogSchemaVersion,
				Sessions: []RemoteCatalogSession{{
					LifecycleID: [16]byte{1}, Name: "work", State: RemoteCatalogSessionUp,
					Tabs: []RemoteCatalogTab{tab},
				}},
			})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			encoded, err := json.Marshal(tab)
			require.NoError(t, err)
			require.JSONEq(t, tt.json, string(encoded))
			var decoded RemoteCatalogTab
			require.NoError(t, json.Unmarshal(encoded, &decoded))
			require.Equal(t, tab, decoded)
		})
	}
}

func TestRemoteCatalogTabRejectsUnknownAgentText(t *testing.T) {
	var tab RemoteCatalogTab
	require.Error(t, json.Unmarshal([]byte(`{"agent":"idle"}`), &tab))
}
