package catalogue

import (
	"encoding/json"
	"strings"
	"testing"

	"bnema.dev/vev/internal/domain"
	"github.com/stretchr/testify/require"
)

func validContentHit() ContentSearchHit {
	return ContentSearchHit{LifecycleID: domain.SessionLifecycleID{1}, Session: "work", TabID: "t_1", Tab: "shell", Text: "go test ./..."}
}

// TestContentSearchBudgetKeepsEscapedResultsValid fills a result with the
// most escape-dense hits allowed: the budget stops it before the encoded
// bound, so the result stays valid.
func TestContentSearchBudgetKeepsEscapedResultsValid(t *testing.T) {
	result := ContentSearchResult{SchemaVersion: ContentSearchSchemaVersion, Partial: true}
	var budget ContentSearchBudget
	hit := validContentHit()
	hit.Text = strings.Repeat("<", ContentSearchMaxTextBytes)
	for len(result.Hits) < ContentSearchMaxHits && budget.Fits(hit) {
		result.Hits = append(result.Hits, hit)
	}
	require.Less(t, len(result.Hits), ContentSearchMaxHits, "escaping must hit the byte budget first")
	require.NoError(t, ValidateContentSearchResult(result))
	encoded, err := json.Marshal(result)
	require.NoError(t, err)
	require.LessOrEqual(t, len(encoded)+1, ContentSearchMaxBytes)
}

func TestContentSearchTerms(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  []string
		ok    bool
	}{
		{name: "folds and splits", query: "  Go   TEST ", want: []string{"go", "test"}, ok: true},
		{name: "empty", query: "   "},
		{name: "control rune", query: "a\x1bb"},
		{name: "too many terms", query: strings.Repeat("a ", ContentSearchMaxTerms+1)},
		{name: "too long", query: strings.Repeat("a", ContentSearchMaxQueryRunes+1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ContentSearchTerms(tt.query)
			require.Equal(t, tt.ok, ok)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestValidateContentSearchResult(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*ContentSearchResult)
		ok     bool
	}{
		{name: "valid", mutate: func(*ContentSearchResult) {}, ok: true},
		{name: "empty", mutate: func(r *ContentSearchResult) { r.Hits = nil }, ok: true},
		{name: "wrong schema", mutate: func(r *ContentSearchResult) { r.SchemaVersion++ }},
		{name: "zero lifecycle", mutate: func(r *ContentSearchResult) { r.Hits[0].LifecycleID = domain.SessionLifecycleID{} }},
		{name: "bad session name", mutate: func(r *ContentSearchResult) { r.Hits[0].Session = "a b" }},
		{name: "bad tab ID", mutate: func(r *ContentSearchResult) { r.Hits[0].TabID = "" }},
		{name: "control rune in text", mutate: func(r *ContentSearchResult) { r.Hits[0].Text = "a\x1b[31mb" }},
		{name: "text too long", mutate: func(r *ContentSearchResult) { r.Hits[0].Text = strings.Repeat("a", ContentSearchMaxTextBytes+1) }},
		{name: "too many hits", mutate: func(r *ContentSearchResult) {
			r.Hits = make([]ContentSearchHit, ContentSearchMaxHits+1)
			for i := range r.Hits {
				r.Hits[i] = validContentHit()
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := ContentSearchResult{SchemaVersion: ContentSearchSchemaVersion, Hits: []ContentSearchHit{validContentHit()}}
			tt.mutate(&r)
			err := ValidateContentSearchResult(r)
			if tt.ok {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
		})
	}
}

func TestParseContentSearchResult(t *testing.T) {
	valid, err := json.Marshal(ContentSearchResult{SchemaVersion: ContentSearchSchemaVersion, Hits: []ContentSearchHit{validContentHit()}, Partial: true})
	require.NoError(t, err)
	tests := []struct {
		name string
		data string
		ok   bool
	}{
		{name: "valid", data: string(valid), ok: true},
		{name: "valid with newline", data: string(valid) + "\n", ok: true},
		{name: "truncated", data: string(valid[:len(valid)-3])},
		{name: "trailing garbage", data: string(valid) + "{}"},
		{name: "oversized", data: strings.Repeat(" ", ContentSearchMaxBytes+1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseContentSearchResult(tt.data)
			if !tt.ok {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.True(t, got.Partial)
			require.Equal(t, []ContentSearchHit{validContentHit()}, got.Hits)
		})
	}
}

func TestContentSearchLineText(t *testing.T) {
	tests := []struct {
		name string
		line string
		want string
	}{
		{name: "collapses blanks", line: "  a \t  b   ", want: "a b"},
		{name: "drops controls", line: "a\x1b[31mb\x00c", want: "a [31mb c"},
		{name: "bidi becomes space", line: "a\u202eb", want: "a b"},
		{name: "cuts on a rune boundary", line: strings.Repeat("é", ContentSearchMaxTextBytes), want: strings.Repeat("é", ContentSearchMaxTextBytes/2)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ContentSearchLineText(tt.line)
			require.Equal(t, tt.want, got)
			require.LessOrEqual(t, len(got), ContentSearchMaxTextBytes)
		})
	}
}

// TestAppendContentSearchLineText pins the rune variant: it appends after
// dst, turns runes that are not Unicode scalars into a space, and keeps the
// byte bound for the appended text.
func TestAppendContentSearchLineText(t *testing.T) {
	got := AppendContentSearchLineText([]byte("keep:"), []rune{'a', 0xD800, 'b', -1, 0x110000, 'c'})
	require.Equal(t, "keep:a b c", string(got))

	long := append([]rune(strings.Repeat("a", ContentSearchMaxTextBytes-1)), 0xD800, 0xD800)
	require.LessOrEqual(t, len(AppendContentSearchLineText(nil, long)), ContentSearchMaxTextBytes)
}
