package domain

import (
	"errors"
	"slices"
	"unicode/utf8"

	"bnema.dev/libnefer/mux/snapshot"
)

// IncarnationID permanently distinguishes uses of the same session name.
type IncarnationID = snapshot.IncarnationID

// CheckpointRef identifies one immutable snapshot manifest.
type CheckpointRef = snapshot.CheckpointRef

// CatalogueTabRecord is the durable ordered metadata for one stopped tab.
// StableID is empty for records migrated from the legacy TabNames-only format.
type CatalogueTabRecord struct {
	StableID TabStableID
	Name     string
}

// CatalogueRecord is the durable source of truth for one named session.
type CatalogueRecord struct {
	Name          string
	IncarnationID IncarnationID
	Cwd           string
	CreatedAt     int64
	UpdatedAt     int64
	LastUsedSeq   uint64
	// TabNames remains the compatibility metadata consumed by older recovery
	// paths. TabRecords is authoritative when present and retains trailing
	// unnamed tabs instead of silently trimming them.
	TabNames       []string
	TabRecords     []CatalogueTabRecord
	Committed      *CheckpointRef
	DegradedReason string
}

// Equal reports canonical value equality, including ordered tab names and
// pointed-to checkpoint values rather than pointer identity.
func (r CatalogueRecord) Equal(other CatalogueRecord) bool {
	return r.Name == other.Name && r.IncarnationID == other.IncarnationID && r.Cwd == other.Cwd &&
		r.CreatedAt == other.CreatedAt && r.UpdatedAt == other.UpdatedAt && r.LastUsedSeq == other.LastUsedSeq &&
		slices.Equal(r.TabNames, other.TabNames) && slices.Equal(r.TabRecords, other.TabRecords) && r.Committed.Equal(other.Committed) &&
		r.DegradedReason == other.DegradedReason
}

// CatalogueMetadataUpdate changes mutable runtime metadata for one catalogue
// incarnation without carrying authority-owned recovery or checkpoint fields.
type CatalogueMetadataUpdate struct {
	Name          string
	IncarnationID IncarnationID
	Cwd           *string
	UpdatedAt     *int64
	LastUsedSeq   *uint64
	TabNames      *[]string
	TabRecords    *[]CatalogueTabRecord
}

// MetadataUpdate returns a complete mutable-metadata update for r. Catalogue
// implementations retain all recovery and checkpoint fields they own.
func (r CatalogueRecord) MetadataUpdate() CatalogueMetadataUpdate {
	cwd, updatedAt, lastUsedSeq := r.Cwd, r.UpdatedAt, r.LastUsedSeq
	tabNames := append([]string(nil), r.TabNames...)
	tabRecords := append([]CatalogueTabRecord(nil), r.TabRecords...)
	return CatalogueMetadataUpdate{
		Name: r.Name, IncarnationID: r.IncarnationID,
		Cwd: &cwd, UpdatedAt: &updatedAt, LastUsedSeq: &lastUsedSeq, TabNames: &tabNames, TabRecords: &tabRecords,
	}
}

// Validate rejects catalogue states that cannot be restored deterministically.
func (r CatalogueRecord) Validate() error {
	if err := ValidateSessionName(r.Name); err != nil {
		return err
	}
	if r.IncarnationID == (IncarnationID{}) {
		return errors.New("zero catalogue incarnation ID")
	}

	for _, tab := range r.TabRecords {
		if tab.StableID != "" {
			if err := ValidateTabStableID(tab.StableID); err != nil {
				return errors.New("invalid catalogue tab metadata")
			}
		}
		if !utf8.ValidString(tab.Name) {
			return errors.New("invalid catalogue tab metadata")
		}
	}
	if r.DegradedReason != "" && r.Committed == nil {
		return errors.New("broken session has no committed checkpoint")
	}
	if r.Committed != nil {
		if r.Committed.Generation == 0 {
			return errors.New("zero checkpoint generation")
		}
		if r.Committed.ManifestDigest == ([32]byte{}) {
			return errors.New("zero checkpoint manifest digest")
		}
	}
	return nil
}
