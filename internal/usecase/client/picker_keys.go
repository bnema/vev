package client

import (
	"bnema.dev/vev/internal/usecase/picker"
)

// Picker keys.
//
// The picker has two focus modes, like vim:
//
//   - List: j/k and the arrows move, g/G jump to the ends, h/l and the
//     horizontal arrows fold sections, Enter opens, / or i focuses the query,
//     Tab switches between the Sessions and Content tabs, s toggles the sort,
//     r renames and x deletes the session under the cursor, q closes. Esc
//     clears a filter first, then closes.
//   - Search: printable keys type into the query, which filters as it
//     changes; the arrows, Ctrl+N/P, and PageUp/PageDown move; the line
//     editing keys (Left/Right, Home/End, Ctrl+A/E/W/U, Delete, Backspace)
//     edit; Enter opens; Esc returns to the list and keeps the filter.
//
// Rename edits the new session name (Enter renames, Esc cancels); a delete
// confirmation answers y and cancels on any other key. Ctrl+C always closes.

// pickerPageRows is how far PageUp and PageDown move.
const pickerPageRows = 10

// pickerOp is the presentation decision one driver operation asks the attach
// loop to carry out. Close wins over commit when both land in one op,
// mirroring the overlay exit short-circuit.
type pickerOp struct {
	commit bool
	kill   bool
	close  bool
	// exit marks the explicit exit key (Ctrl+C). It always travels with close:
	// over a live attachment it cancels back to that attachment like any close,
	// and only a picker with no attachment to return to ends the process on it.
	exit bool
	// killKey is the presented row a confirmed delete names.
	killKey string
	// rename carries a confirmed session rename: the row key and new name.
	rename *pickerRename
}

// pickerRename is one confirmed rename of the session behind a row.
type pickerRename struct {
	key  string
	name string
}

// pickerEditKeys maps line-editing keys to query and rename edits.
var pickerEditKeys = map[string]picker.SearchEdit{
	"Backspace": picker.EditBackspace,
	"Delete":    picker.EditDelete,
	"Left":      picker.EditLeft,
	"Right":     picker.EditRight,
	"Home":      picker.EditHome,
	"Ctrl+A":    picker.EditHome,
	"End":       picker.EditEnd,
	"Ctrl+E":    picker.EditEnd,
	"Ctrl+W":    picker.EditDeleteWord,
	"Ctrl+U":    picker.EditDeleteToStart,
}

// drive applies ui-driver keys and text to an open loop, in order. It is the
// automation entry; terminal input goes through apply.
func (loop *pickerLoop) drive(keys []string, text string) (op pickerOp, changed bool) {
	events := make([]pickerEvent, 0, len(keys)+1)
	for _, key := range keys {
		events = append(events, pickerEvent{kind: pickerEventKey, key: key})
	}
	if text != "" {
		events = append(events, pickerEvent{kind: pickerEventPaste, text: text})
	}
	return loop.apply(events)
}

// apply applies one decoded batch in arrival order. Every event is applied:
// a terminal read can legitimately carry several keystrokes, so batch size
// never decides whether input is a command. A bracketed paste arrives as one
// paste event and is only ever inserted as text.
func (loop *pickerLoop) apply(events []pickerEvent) (op pickerOp, changed bool) {
	if loop == nil || loop.model == nil || len(events) == 0 {
		return pickerOp{}, false
	}
	for _, event := range events {
		eventOp, eventChanged := loop.event(event)
		changed = changed || eventChanged
		if eventOp.close {
			return pickerOp{close: true, exit: eventOp.exit}, changed
		}
		op.commit = op.commit || eventOp.commit
		if eventOp.kill {
			op.kill, op.killKey = true, eventOp.killKey
		}
		if eventOp.rename != nil {
			op.rename = eventOp.rename
		}
	}
	return op, changed
}

// event applies one event in the model's current mode.
func (loop *pickerLoop) event(event pickerEvent) (pickerOp, bool) {
	m := loop.model
	if event.kind == pickerEventKey && event.key == "Ctrl+C" {
		// The byte itself never reaches a text field. It is the explicit exit.
		return pickerOp{close: true, exit: true}, false
	}
	key, r := event.key, event.r
	if event.kind == pickerEventKey && len(key) == 1 {
		// A printable ASCII key is also its rune.
		r = rune(key[0])
	}
	switch m.Mode() {
	case picker.ModeConfirmDelete:
		if event.kind != pickerEventPaste && (r == 'y' || r == 'Y') {
			if key, ok := m.ConfirmDelete(); ok {
				return pickerOp{kill: true, killKey: key}, true
			}
			return pickerOp{}, true
		}
		m.CancelAction()
		return pickerOp{}, true
	case picker.ModeRename:
		return loop.renameEvent(event, key, r)
	case picker.ModeSearch:
		return loop.searchEvent(event, key, r)
	default:
		return loop.listEvent(event, key)
	}
}

func (loop *pickerLoop) renameEvent(event pickerEvent, key string, r rune) (pickerOp, bool) {
	m := loop.model
	switch {
	case event.kind == pickerEventPaste:
		m.InsertRenameText(event.text)
	case key == "Enter":
		rowKey, name, ok := m.CommitRename()
		if !ok {
			return pickerOp{}, true
		}
		return pickerOp{rename: &pickerRename{key: rowKey, name: name}}, true
	case key == "Escape":
		m.CancelAction()
	case pickerEditKeys[key] != 0:
		m.EditRename(pickerEditKeys[key])
	case r != 0:
		m.InsertRename(r)
	default:
		return pickerOp{}, false
	}
	return pickerOp{}, true
}

func (loop *pickerLoop) searchEvent(event pickerEvent, key string, r rune) (pickerOp, bool) {
	m := loop.model
	switch {
	case event.kind == pickerEventPaste:
		m.InsertSearchText(event.text)
	case key == "Enter":
		return loop.enter()
	case key == "Escape":
		m.LeaveSearch()
	case key == "Up" || key == "Ctrl+P":
		m.Up()
	case key == "Down" || key == "Ctrl+N":
		m.Down()
	case key == "PageUp":
		m.PageUp(pickerPageRows)
	case key == "PageDown":
		m.PageDown(pickerPageRows)
	case key == "Tab" || key == "Shift+Tab":
		return pickerOp{}, m.SwitchTab()
	case pickerEditKeys[key] != 0:
		m.EditSearch(pickerEditKeys[key])
	case r != 0:
		m.InsertSearch(r)
	default:
		return pickerOp{}, false
	}
	return pickerOp{}, true
}

func (loop *pickerLoop) listEvent(event pickerEvent, key string) (pickerOp, bool) {
	m := loop.model
	if event.kind == pickerEventPaste {
		// A paste in the list starts a search with it.
		m.EnterSearch()
		m.InsertSearchText(event.text)
		return pickerOp{}, true
	}
	switch key {
	case "Up", "k", "Ctrl+P":
		m.Up()
	case "Down", "j", "Ctrl+N":
		m.Down()
	case "PageUp", "Ctrl+U":
		m.PageUp(pickerPageRows)
	case "PageDown", "Ctrl+D":
		m.PageDown(pickerPageRows)
	case "g", "Home":
		m.Top()
	case "G", "End":
		m.Bottom()
	case "Left", "h":
		return pickerOp{}, m.Tab() == picker.TabSessions && m.Left()
	case "Right", "l":
		return pickerOp{}, m.Tab() == picker.TabSessions && m.Right()
	case "Enter":
		return loop.enter()
	case "/", "i":
		m.EnterSearch()
	case "Tab", "Shift+Tab":
		return pickerOp{}, m.SwitchTab()
	case "s":
		if m.Tab() != picker.TabSessions {
			return pickerOp{}, false
		}
		return pickerOp{}, loop.toggleSort()
	case "r":
		return pickerOp{}, m.StartRename()
	case "x":
		return pickerOp{}, m.StartConfirmDelete()
	case "q":
		return pickerOp{close: true}, false
	case "Escape":
		if m.Filtered() {
			m.ClearSearch()
			return pickerOp{}, true
		}
		return pickerOp{close: true}, false
	default:
		return pickerOp{}, false
	}
	return pickerOp{}, true
}

// enter opens the cursor row, or folds the section header under the cursor.
func (loop *pickerLoop) enter() (pickerOp, bool) {
	m := loop.model
	if m.Tab() == picker.TabSessions && m.CursorOnSection() {
		return pickerOp{}, m.ToggleSection()
	}
	// Commit is typed at the call site via selection; the key itself sends
	// zero bytes toward the PTY.
	return pickerOp{commit: true}, false
}
