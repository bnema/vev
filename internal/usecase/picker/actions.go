package picker

import (
	"strings"
	"unicode"

	"bnema.dev/vev/internal/protocol"
)

// MaxRenameRunes bounds the rename field.
const MaxRenameRunes = 64

// renameTarget reports the row key and current name of the session under the
// cursor when it may be renamed: a live local session, named by its own row
// or by one of its tab rows.
func (m *Model) renameTarget() (key, name string, ok bool) {
	if m == nil || m.tab != TabSessions || m.selected < 0 || m.selected >= len(m.rows) {
		return "", "", false
	}
	r := m.rows[m.selected]
	if r.section() || r.line.Stopped || r.line.Actions&protocol.PickerCanKill == 0 {
		return "", "", false
	}
	name = m.CursorContext()
	if name == "" {
		return "", "", false
	}
	return r.line.Key, name, true
}

// StartRename opens the rename field on the session under the cursor,
// prefilled with its current name, and reports whether it did.
func (m *Model) StartRename() bool {
	key, name, ok := m.renameTarget()
	if !ok {
		return false
	}
	m.searchBack = m.searchActive
	m.searchActive = false
	m.mode = ModeRename
	m.renameKey = key
	m.rename.SetValue(name)
	return true
}

// RenameValue is the rename field's text.
func (m *Model) RenameValue() string {
	if m == nil {
		return ""
	}
	return m.rename.Value()
}

// RenameCaret is the rename field's caret position in runes.
func (m *Model) RenameCaret() int {
	if m == nil {
		return 0
	}
	return m.rename.Caret()
}

// InsertRename types r into the rename field. Session names admit no spaces
// or control runes.
func (m *Model) InsertRename(r rune) {
	if m == nil || m.mode != ModeRename || !unicode.IsPrint(r) || unicode.IsSpace(r) || m.rename.Len() >= MaxRenameRunes {
		return
	}
	m.rename.Insert(r)
}

// InsertRenameText types pasted text into the rename field.
func (m *Model) InsertRenameText(text string) {
	for _, r := range text {
		m.InsertRename(r)
	}
}

// EditRename applies one editing key to the rename field.
func (m *Model) EditRename(edit SearchEdit) {
	if m == nil || m.mode != ModeRename {
		return
	}
	switch edit {
	case EditBackspace:
		m.rename.Backspace()
	case EditDelete:
		m.rename.Delete()
	case EditLeft:
		m.rename.Left()
	case EditRight:
		m.rename.Right()
	case EditHome:
		m.rename.Home()
	case EditEnd:
		m.rename.End()
	case EditDeleteWord:
		m.rename.DeleteWordBefore()
	case EditDeleteToStart:
		m.rename.DeleteToStart()
	}
}

// CommitRename closes the rename field and reports the row key and the new
// name. It reports false, and keeps the field open, when the name is empty;
// an unchanged name closes the field without a rename.
func (m *Model) CommitRename() (key, name string, ok bool) {
	if m == nil || m.mode != ModeRename {
		return "", "", false
	}
	name = strings.TrimSpace(m.rename.Value())
	if name == "" {
		return "", "", false
	}
	key = m.renameKey
	current := ""
	if idx := m.rowIndex(key); idx >= 0 {
		current = m.contextOf(idx)
	}
	m.endAction()
	if name == current {
		return "", "", false
	}
	return key, name, true
}

// StartConfirmDelete asks to confirm deleting the row under the cursor and
// reports whether the row may be deleted.
func (m *Model) StartConfirmDelete() bool {
	if m == nil || m.tab != TabSessions {
		return false
	}
	line, ok := m.Selected()
	if !ok || line.Actions&protocol.PickerCanKill == 0 {
		return false
	}
	m.searchBack = m.searchActive
	m.searchActive = false
	m.mode = ModeConfirmDelete
	m.renameKey = line.Key
	return true
}

// ConfirmDelete closes the confirmation and reports the row key to delete.
func (m *Model) ConfirmDelete() (string, bool) {
	if m == nil || m.mode != ModeConfirmDelete {
		return "", false
	}
	key := m.renameKey
	m.endAction()
	return key, key != "" && m.rowIndex(key) >= 0
}

// CancelAction closes the rename field or the delete confirmation.
func (m *Model) CancelAction() {
	if m == nil || (m.mode != ModeRename && m.mode != ModeConfirmDelete) {
		return
	}
	m.endAction()
}

func (m *Model) endAction() {
	m.mode = ModeList
	m.renameKey = ""
	m.rename.SetValue("")
	m.searchActive = m.searchBack
	m.searchBack = false
}

// ActionLabel is the session name the open action applies to.
func (m *Model) ActionLabel() string {
	if m == nil || m.renameKey == "" {
		return ""
	}
	idx := m.rowIndex(m.renameKey)
	if idx < 0 {
		return ""
	}
	if m.mode == ModeConfirmDelete && m.rows[idx].line.Kind == protocol.PickerLineTab {
		return m.rows[idx].context
	}
	return m.contextOf(idx)
}

// settleActionMode closes an open action whose row left the publication.
func (m *Model) settleActionMode() {
	if m.mode != ModeRename && m.mode != ModeConfirmDelete {
		return
	}
	if m.rowIndex(m.renameKey) < 0 {
		m.endAction()
	}
}

func (m *Model) rowIndex(key string) int {
	if key == "" {
		return -1
	}
	for i, r := range m.rows {
		if r.line.Key == key {
			return i
		}
	}
	return -1
}

func (m *Model) contextOf(idx int) string {
	r := m.rows[idx]
	if r.line.Kind == protocol.PickerLineTab {
		return r.context
	}
	return r.line.Label
}
