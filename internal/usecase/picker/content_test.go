package picker

import (
	"strings"
	"testing"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"github.com/stretchr/testify/require"
)

func contentModel(t *testing.T) *Model {
	t.Helper()
	session := protocol.PickerLine{Key: "w", Kind: protocol.PickerLineSession, Label: "work"}
	return New([]protocol.PickerLine{
		session,
		tabLine("w1", "shell", protocol.PickerCanNavigate|protocol.PickerCanKill),
		tabLine("w2", "logs", protocol.PickerCanNavigate|protocol.PickerCanKill),
	}, Config{Intent: protocol.PickerIntentNavigation})
}

func typeQuery(m *Model, query string) {
	m.EnterSearch()
	for _, r := range query {
		m.InsertSearch(r)
	}
}

func TestContentRequestOncePerQuery(t *testing.T) {
	m := contentModel(t)
	typeQuery(m, "fail")
	_, ok := m.ContentRequest()
	require.False(t, ok, "the Sessions tab never asks for content")

	require.True(t, m.SwitchTab())
	require.Equal(t, TabContent, m.Tab())
	first, ok := m.ContentRequest()
	require.True(t, ok)
	require.Equal(t, "fail", first.Query)
	_, ok = m.ContentRequest()
	require.False(t, ok, "one request per distinct query")

	m.InsertSearch('s')
	second, ok := m.ContentRequest()
	require.True(t, ok)
	require.Greater(t, second.Generation, first.Generation)

	require.False(t, m.ApplyContent(first.Generation, []ContentHit{{Key: "w1", Text: "old"}}, false, ""), "a superseded answer is dropped")
	require.True(t, m.ApplyContent(second.Generation, []ContentHit{{Key: "w2", Session: "work", Tab: "logs", Text: "FAILS here"}}, false, ""))
	line, ok := m.Selected()
	require.True(t, ok)
	require.Equal(t, "w2", line.Key, "a content hit opens its tab row")
}

func TestContentRequestNeedsTwoRunes(t *testing.T) {
	m := contentModel(t)
	m.SwitchTab()
	typeQuery(m, "f")
	_, ok := m.ContentRequest()
	require.False(t, ok)
	frame := m.Render(domain.Size{Cols: 80, Rows: 10}, Preview{})
	require.Contains(t, rowText(frame.Row(listTop)), "type at least 2 characters")
}

// TestContentAnswerAfterClearedQueryIsDropped pins that an answer arriving
// after the user cleared the query is neither shown nor committable.
func TestContentAnswerAfterClearedQueryIsDropped(t *testing.T) {
	m := contentModel(t)
	m.SwitchTab()
	typeQuery(m, "pa")
	request, ok := m.ContentRequest()
	require.True(t, ok)
	m.LeaveSearch()
	m.ClearSearch()
	retire, ok := m.ContentRequest()
	require.True(t, ok)
	require.True(t, retire.Retire(), "the cleared query retires the running search")
	_, ok = m.ContentRequest()
	require.False(t, ok)

	require.False(t, m.ApplyContent(request.Generation, []ContentHit{{Key: "w2", Session: "work", Tab: "logs", Text: "panic: nil map"}}, false, ""))
	_, ok = m.Selected()
	require.False(t, ok, "a cancelled search opens nothing")
	frame := m.Render(domain.Size{Cols: 80, Rows: 10}, Preview{})
	require.NotContains(t, rowText(frame.Row(listTop)), "panic")
}

func TestContentHitWithoutRowIsNotCommittable(t *testing.T) {
	m := contentModel(t)
	m.SwitchTab()
	typeQuery(m, "gone")
	request, _ := m.ContentRequest()
	m.ApplyContent(request.Generation, []ContentHit{{Session: "old", Tab: "x", Text: "gone line"}}, false, "")
	_, ok := m.Selected()
	require.False(t, ok)
}

func TestContentRenderHighlightsAndShowsWhere(t *testing.T) {
	m := contentModel(t)
	m.SwitchTab()
	typeQuery(m, "panic")
	request, _ := m.ContentRequest()
	m.ApplyContent(request.Generation, []ContentHit{{Key: "w1", Session: "work", Tab: "shell", Text: "goroutine 1 panic: nil map"}}, true, "")
	frame := m.Render(domain.Size{Cols: 80, Rows: 10}, Preview{})
	header := rowText(frame.Row(0))
	require.Contains(t, header, "[Content]")
	require.Contains(t, header, "1 line · partial")
	row := rowText(frame.Row(listTop))
	require.Contains(t, row, "work › shell")
	require.Contains(t, row, "panic: nil map")
	x := strings.Index(string([]rune(row)), "panic")
	require.True(t, frame.At(len([]rune(row[:x])), listTop).Style.Bold, "the query word is highlighted")
}

func TestContentErrorIsShown(t *testing.T) {
	m := contentModel(t)
	m.SwitchTab()
	typeQuery(m, "fail")
	request, _ := m.ContentRequest()
	require.True(t, m.ContentLoading())
	m.ApplyContent(request.Generation, nil, false, "search unavailable: daemon not reachable")
	require.False(t, m.ContentLoading())
	frame := m.Render(domain.Size{Cols: 80, Rows: 10}, Preview{})
	require.Contains(t, rowText(frame.Row(listTop)), "daemon not reachable")
}

func TestMoveIntentHasNoContentTab(t *testing.T) {
	m := New([]protocol.PickerLine{tabLine("a", "shell", protocol.PickerCanMove)}, Config{Intent: protocol.PickerIntentMoveTab})
	require.False(t, m.SwitchTab())
	frame := m.Render(domain.Size{Cols: 80, Rows: 10}, Preview{})
	require.NotContains(t, rowText(frame.Row(0)), "Content")
}

func TestRenameAndDeleteModes(t *testing.T) {
	m := contentModel(t)
	require.True(t, m.StartRename())
	require.Equal(t, ModeRename, m.Mode())
	require.Equal(t, "work", m.RenameValue(), "the field starts with the session name")
	m.InsertRename(' ')
	require.Equal(t, "work", m.RenameValue(), "session names take no spaces")
	m.InsertRename('2')
	key, name, ok := m.CommitRename()
	require.True(t, ok)
	require.Equal(t, "w1", key)
	require.Equal(t, "work2", name)
	require.Equal(t, ModeList, m.Mode())

	require.True(t, m.StartConfirmDelete())
	frame := m.Render(domain.Size{Cols: 80, Rows: 10}, Preview{})
	require.Contains(t, rowText(frame.Row(9)), "delete work?")
	m.CancelAction()
	require.Equal(t, ModeList, m.Mode())

	require.True(t, m.StartConfirmDelete())
	key, ok = m.ConfirmDelete()
	require.True(t, ok)
	require.Equal(t, "w1", key)
}

func TestActionClosesWhenItsRowLeaves(t *testing.T) {
	m := contentModel(t)
	require.True(t, m.StartConfirmDelete())
	m.ReplaceLines([]protocol.PickerLine{tabLine("w2", "logs", protocol.PickerCanNavigate|protocol.PickerCanKill)}, protocol.PickerCursor{Index: -1})
	require.Equal(t, ModeList, m.Mode())
}

func TestStoppedAndRemoteRowsCannotBeRenamed(t *testing.T) {
	stopped := tabLine("s1", "shell", protocol.PickerCanNavigate|protocol.PickerCanKill)
	stopped.Stopped = true
	remote := tabLine("r1", "shell", protocol.PickerCanNavigate)
	for _, line := range []protocol.PickerLine{stopped, remote} {
		m := New([]protocol.PickerLine{line}, Config{Intent: protocol.PickerIntentNavigation})
		require.False(t, m.StartRename(), "row %s", line.Key)
	}
}

func TestCaretFollowsTheFocusedLine(t *testing.T) {
	size := domain.Size{Cols: 40, Rows: 10}
	m := contentModel(t)
	_, _, ok := m.Caret(size)
	require.False(t, ok, "no caret while the list has focus")

	typeQuery(m, "abc")
	m.EditSearch(EditLeft)
	x, y, ok := m.Caret(size)
	require.True(t, ok)
	require.Equal(t, 1, y, "the query line is the second row")
	require.Equal(t, len(queryPrompt)+2, x)

	frame := m.Render(size, Preview{})
	require.True(t, strings.HasPrefix(rowText(frame.Row(1)), "> abc"), "the typed text is visible: %q", rowText(frame.Row(1)))

	m.LeaveSearch()
	frame = m.Render(size, Preview{})
	require.True(t, strings.HasPrefix(rowText(frame.Row(1)), "> abc"), "the filter stays visible after Esc")
	_, _, ok = m.Caret(size)
	require.False(t, ok)
}

func TestLongQueryScrollsToKeepTheCaret(t *testing.T) {
	size := domain.Size{Cols: 20, Rows: 10}
	m := contentModel(t)
	typeQuery(m, strings.Repeat("x", 40)+"END")
	x, _, ok := m.Caret(size)
	require.True(t, ok)
	require.Less(t, x, size.Cols)
	frame := m.Render(size, Preview{})
	require.Contains(t, rowText(frame.Row(1)), "END")
}

func TestHeaderShowsCountsAndSort(t *testing.T) {
	m := New(foldFixture(), Config{Intent: protocol.PickerIntentNavigation, Sort: SortGrouped})
	frame := m.Render(domain.Size{Cols: 80, Rows: 12}, Preview{})
	header := rowText(frame.Row(0))
	require.Contains(t, header, "[Sessions]")
	require.Contains(t, header, "3 sessions · grouped")
	typeQuery(m, "db")
	frame = m.Render(domain.Size{Cols: 80, Rows: 12}, Preview{})
	require.Contains(t, rowText(frame.Row(0)), "1 match · 3 sessions")
	require.Contains(t, rowText(frame.Row(listTop)), "api › db", "a ranked tab names its session")
}
