# Session navigation

## Session picker

Open it with `SSP` in the palette. It lists local sessions and, if you added hosts, remote sessions as `session@host`.

The picker has two tabs, switched with Tab:

- **Sessions** lists sessions and their tabs. The query fuzzy-matches session names, tab names, and pane titles; the best match comes first, and a tab shows its session (`work › shell`).
- **Content** searches the scrollback of your local live sessions for lines that contain every query word, newest first. Enter opens the tab the line is in.

Like vim, the list and the query line take turns having focus.

| Key (list) | Action |
|---|---|
| ↑/↓ or `j`/`k` | move |
| `g`/`G`, PageUp/PageDown | jump to the top or bottom, or by a page |
| Enter | open the session or tab |
| `/` or `i` | type in the query line |
| Tab | switch between Sessions and Content |
| `s` | switch sort: recent first, or named before numbered |
| `r` | rename the selected session |
| `x` | delete the selected session (asks to confirm with `y`) |
| Escape | clear the query, then close |
| `q` | close and go back |

| Key (query line) | Action |
|---|---|
| letters | type; the list filters as you type |
| ↑/↓, Ctrl+N/Ctrl+P | move through the matches |
| ←/→, Home/End, Ctrl+A/Ctrl+E | move the cursor |
| Backspace, Delete, Ctrl+W, Ctrl+U | delete a character, a word, or everything before the cursor |
| Enter | open the selected row |
| Escape | back to the list; the query keeps filtering |

- Each row can expand to show its tabs, with a live preview of the selected one. When the pane's screen is short, for example after a daemon restart or a `clear -x`, the preview fills the space above with the newest scrollback.
- Remote sessions that cannot be opened show a tag such as `down` or `broken`.
- While the picker is open, your keys never reach the shell underneath.
- The sort you choose stays for as long as the client runs.
- The Content tab reads scrollback without loading it all: one compressed page at a time, for up to 2 seconds per search, and at most 20 lines per pane. Stopped and remote sessions are not searched.

## Jumping between sessions

| Code / key | Action |
|---|---|
| `BCK` | back to the previous session |
| `JRS <rank>` | jump to a recent session by rank |
| Alt+a | jump to a tab that needs attention (bell), else to a finished agent you have not seen |
| `CNS` | create a named session; asks where when several daemons are available |
| `CES` | create a numbered session |

When the session you are in ends (its last shell exits, or it is killed), vev takes you back to the previous session, like `BCK`. If that one cannot be opened, it tries the one before. With no previous session, the picker opens. If the picker is already open when the session ends, it stays open. Keys typed before the previous session is on screen are dropped, so they never run in the wrong shell.

Recent-session history belongs to one client and is not saved. A new client starts with an empty history. A session that rings a bell, or whose agent waits for you or has finished, also shows in the history, after the sessions this client visited. A bell or a finished agent leaves it once any client sees it; a waiting agent leaves it when it stops waiting.

Alt+a goes to the oldest bell first: in the current session, then in other sessions, then on other daemons. With no bell left, it goes to the agent tab that finished first, current session first; finished agents on other daemons are not reached. The tab you are viewing is skipped, so pressing Alt+a again moves on.

A vev window only counts as seeing a bell while it has focus. With several vev windows open, a window on another workspace or behind another app never clears a bell, so the window you are using still shows it. This needs a terminal with focus reporting, such as kitty, foot, WezTerm, or Ghostty; other terminals keep treating every open window as seen. Focusing a vev window also resizes the session content to that window.

## Move panes and tabs

- `MFP` moves the focused pane to another tab.
- `MAT` moves the current tab to another session.

Both open a small picker to choose the destination.
