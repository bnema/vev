package catalogue

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"bnema.dev/vev/internal/domain"
)

// ContentSearchSlug is the control command that runs a scrollback search.
const ContentSearchSlug = "content-search"

// ContentSearchSchemaVersion versions the scrollback search result schema
// independently from the binary session protocol.
const ContentSearchSchemaVersion uint16 = 1

// Content search bounds. A result is one control reply, so it stays far below
// the 1 MiB control envelope ceiling.
const (
	ContentSearchMaxQueryRunes  = 256
	ContentSearchMaxTerms       = 8
	ContentSearchMaxHits        = 200
	ContentSearchMaxHitsPerPane = 20
	ContentSearchMaxTextBytes   = 512
	ContentSearchMaxBytes       = 256 << 10
)

// ContentSearchHit is one scrollback line that contains every query word.
// LifecycleID and TabID name the tab it lives in; Text is the line, trimmed
// of trailing blanks and cut to ContentSearchMaxTextBytes.
type ContentSearchHit struct {
	LifecycleID domain.SessionLifecycleID `json:"lifecycle_id"`
	Session     string                    `json:"session"`
	TabID       string                    `json:"tab_id"`
	Tab         string                    `json:"tab"`
	Text        string                    `json:"text"`
}

// ContentSearchResult answers one scrollback search, newest lines first.
// Partial reports that the search stopped at a bound (hit count, time
// budget, per-pane cap, or encoded size) before reading every line.
type ContentSearchResult struct {
	SchemaVersion uint16             `json:"schema_version"`
	Hits          []ContentSearchHit `json:"hits"`
	Partial       bool               `json:"partial,omitempty"`
}

// contentSearchFrameBytes bounds the encoded result without its hits: the
// schema version, the empty hit list, the partial flag, and the newline.
const contentSearchFrameBytes = len(`{"schema_version":65535,"hits":[],"partial":true}`) + 1

// ContentSearchBudget tracks the encoded size of a result as hits are added,
// so a producer stops with a partial answer instead of exceeding
// ContentSearchMaxBytes: JSON escaping can grow text up to six times.
type ContentSearchBudget struct{ used int }

// Fits reports whether hit still fits, and accounts for it when it does.
func (b *ContentSearchBudget) Fits(hit ContentSearchHit) bool {
	if b.used == 0 {
		b.used = contentSearchFrameBytes
	}
	encoded, err := json.Marshal(hit)
	if err != nil {
		return false
	}
	n := len(encoded) + 1 // the separating comma
	if b.used+n > ContentSearchMaxBytes {
		return false
	}
	b.used += n
	return true
}

// ContentSearchTerms folds a query into the lowercase words every matching
// line must contain. It reports false for a query with no word, or one
// beyond the query bounds.
func ContentSearchTerms(query string) ([]string, bool) {
	if utf8.RuneCountInString(query) > ContentSearchMaxQueryRunes || !validText(query) {
		return nil, false
	}
	terms := strings.Fields(strings.ToLower(query))
	if len(terms) == 0 || len(terms) > ContentSearchMaxTerms {
		return nil, false
	}
	return terms, true
}

// ValidateContentSearchResult applies the schema and every bound before use.
func ValidateContentSearchResult(r ContentSearchResult) error {
	if r.SchemaVersion != ContentSearchSchemaVersion {
		return &RemoteCatalogVersionMismatchError{Got: r.SchemaVersion, Want: ContentSearchSchemaVersion, Kind: "content search"}
	}
	if len(r.Hits) > ContentSearchMaxHits {
		return fmt.Errorf("%w: too many content hits", ErrRemoteCatalogTooLarge)
	}
	for _, hit := range r.Hits {
		if hit.LifecycleID == (domain.SessionLifecycleID{}) {
			return fmt.Errorf("%w: zero lifecycle ID", ErrInvalidRemoteCatalog)
		}
		if err := domain.ValidateSessionName(hit.Session); err != nil {
			return fmt.Errorf("%w: session name: %v", ErrInvalidRemoteCatalog, err)
		}
		if err := domain.ValidateTabStableID(domain.TabStableID(hit.TabID)); err != nil {
			return fmt.Errorf("%w: invalid tab ID", ErrInvalidRemoteCatalog)
		}
		if !validText(hit.Tab) || !validText(hit.Text) {
			return fmt.Errorf("%w: invalid hit text", ErrInvalidRemoteCatalog)
		}
		if len(hit.Tab) > RemoteCatalogMaxNameBytes || len(hit.Text) > ContentSearchMaxTextBytes {
			return fmt.Errorf("%w: hit text too long", ErrRemoteCatalogTooLarge)
		}
	}
	encoded, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("%w: encoding content search: %v", ErrInvalidRemoteCatalog, err)
	}
	if len(encoded)+1 > ContentSearchMaxBytes {
		return ErrRemoteCatalogTooLarge
	}
	return nil
}

// ParseContentSearchResult decodes and validates one result.
func ParseContentSearchResult(data string) (ContentSearchResult, error) {
	if len(data) > ContentSearchMaxBytes {
		return ContentSearchResult{}, ErrRemoteCatalogTooLarge
	}
	var r ContentSearchResult
	if err := json.Unmarshal([]byte(data), &r); err != nil {
		return ContentSearchResult{}, fmt.Errorf("%w: decoding content search: %v", ErrInvalidRemoteCatalog, err)
	}
	if err := ValidateContentSearchResult(r); err != nil {
		return ContentSearchResult{}, err
	}
	return r, nil
}

// ContentSearchLineText cleans one scrollback line for a hit: control and
// bidi runes become spaces, whitespace runs collapse, and the text is cut to
// ContentSearchMaxTextBytes on a rune boundary.
func ContentSearchLineText(line string) string {
	return string(AppendContentSearchLineText(nil, []rune(line)))
}

// AppendContentSearchLineText appends the cleaned text of one scrollback row
// to dst, exactly as ContentSearchLineText cleans it. A caller reusing dst
// cleans rows without allocating.
func AppendContentSearchLineText(dst []byte, runes []rune) []byte {
	start := len(dst)
	space := false
	for _, r := range runes {
		if r == utf8.RuneError || !utf8.ValidRune(r) || !validTextRune(r) || r == '\t' || r == ' ' {
			space = len(dst) > start
			continue
		}
		if space {
			if len(dst)-start+1 > ContentSearchMaxTextBytes {
				break
			}
			dst = append(dst, ' ')
			space = false
		}
		if len(dst)-start+utf8.RuneLen(r) > ContentSearchMaxTextBytes {
			break
		}
		dst = utf8.AppendRune(dst, r)
	}
	return dst
}
