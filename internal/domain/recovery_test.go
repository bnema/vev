package domain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCatalogueRecordValidate(t *testing.T) {
	validRef := &CheckpointRef{Generation: 7, ManifestDigest: [32]byte{1}}
	tests := []struct {
		name      string
		record    CatalogueRecord
		wantValid bool
	}{
		{name: "fresh valid", record: CatalogueRecord{Name: "work", IncarnationID: IncarnationID{1}}, wantValid: true},
		{name: "healthy with committed checkpoint valid", record: CatalogueRecord{Name: "work", IncarnationID: IncarnationID{1}, Committed: &CheckpointRef{Generation: 7, ManifestDigest: [32]byte{1}}}, wantValid: true},
		{name: "invalid session name", record: CatalogueRecord{Name: "bad/name", IncarnationID: IncarnationID{1}}},
		{name: "zero incarnation", record: CatalogueRecord{Name: "work"}},
		{name: "broken with committed checkpoint valid", record: CatalogueRecord{Name: "work", IncarnationID: IncarnationID{1}, Committed: validRef, DegradedReason: "missing manifest"}, wantValid: true},
		{name: "broken without committed checkpoint", record: CatalogueRecord{Name: "work", IncarnationID: IncarnationID{1}, DegradedReason: "missing manifest"}},
		{name: "zero checkpoint generation", record: CatalogueRecord{Name: "work", IncarnationID: IncarnationID{1}, Committed: &CheckpointRef{ManifestDigest: [32]byte{1}}}},
		{name: "zero checkpoint digest", record: CatalogueRecord{Name: "work", IncarnationID: IncarnationID{1}, Committed: &CheckpointRef{Generation: 7}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.record.Validate()
			if tt.wantValid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestCatalogueRecordEqualUsesCheckpointValuesAndOrderedTabs(t *testing.T) {
	committed := CheckpointRef{Generation: 2, ManifestDigest: [32]byte{2}}
	left := CatalogueRecord{Name: "work", IncarnationID: IncarnationID{1}, TabNames: []string{"shell", "logs"}, Committed: &committed}
	right := left
	right.TabNames = append([]string(nil), left.TabNames...)
	committedCopy := committed
	right.Committed = &committedCopy
	require.True(t, left.Equal(right))

	right.TabNames[0], right.TabNames[1] = right.TabNames[1], right.TabNames[0]
	require.False(t, left.Equal(right))
	require.True(t, (*CheckpointRef)(nil).Equal(nil))
	require.False(t, left.Committed.Equal(nil))
}
