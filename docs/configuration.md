# Configuration

vev reads `~/.config/vev/config` (`$XDG_CONFIG_HOME` is respected).

- No file means defaults.
- Changes apply live as soon as the file is saved.
- `#` starts a comment at the start of a line or after a space, except inside a quoted word. The file must be UTF-8 and at most 1 MiB; otherwise vev logs a warning and uses the defaults.
- Exception: `web.listen` and `web.origin` need a gateway restart. See [browser terminal](web-terminal.md#listener-and-public-origin).
- Invalid values log a warning and fall back to the default.

The full list with defaults:

```text
# Browser gateway: HTTP listener and browser-facing origin, read at startup.
web.listen = 127.0.0.1:8778
web.origin = http://127.0.0.1:8778

# Theme: auto follows the client; dark/light use neutral built-in defaults.
theme = auto
# In auto mode with palette inheritance enabled, infer a terminal accent.
theme.palette = on
# Accent policy: auto or one exact ANSI slot number from 0 through 15.
theme.accent = auto

# Palette placement: auto, center, top-left, top, top-right, left, right,
# bottom-left, bottom, or bottom-right.
palette.anchor = center

# One floating terminal per tab. An empty command uses the normal shell.
floating.command =
floating.width = 80%
floating.height = 80%

# Let directional keyboard focus continue past a pane edge. Both default off.
nav.overflow-tabs = off
nav.overflow-sessions = off

# Show the focused pane's terminal title in tab labels; off keeps the process name only.
tabs.terminal-title = on

# Agent CLI activity in tab labels (Claude Code, Codex, opencode, zut).
agents.activity = on
# Working spinner: circle, jump, minidot, dot, line, hamburger, star, off, or custom frames.
# The default is line (| / - \), whatever ui.glyphs is.
# agents.spinner = line

# Status glyphs (bell, bell-check, mark): auto, nerd, unicode, or ascii.
ui.glyphs = auto

# Remove a numbered (ephemeral) session when its last client exits.
ephemeral.close-on-exit = on

# Use the kitty keyboard protocol when the terminal supports it (enables Ctrl+1..9).
keyboard.kitty-protocol = on

# Outer terminal colors: auto (detect), truecolor, 256, 16, or mono.
terminal.colors = auto

# Draw typed characters on remote sessions before the server echoes them:
# adaptive (only on a slow link), always, or never.
echo.predict = adaptive

# Rebindable actions. Leave a line out to keep its built-in binding.
open-palette = alt+space
toggle-floating-pane = alt+f
# Jump to the oldest bell, else to the oldest finished agent you have not seen.
jump-attention = alt+a
toggle-mark = alt+m
jump-mark = alt+M
focus-pane-left = alt+h
focus-pane-right = alt+l
focus-pane-up = alt+k
focus-pane-down = alt+j
# Optional pane rearrangement actions are unbound by default.
# consume-or-expel-pane-left = alt+H
# consume-or-expel-pane-right = alt+L
# grow-pane-width, shrink-pane-width, grow-pane-height, shrink-pane-height,
# and equalize-panes are also unbound by default.
switch-tab-1 = alt+1
# ... through switch-tab-9 = alt+9

# Per-pane scrollback: decimal MB; zero disables history.
scrollback.megabytes = 50
# Optional additional line ceiling; zero means byte-only retention.
scrollback.lines = 10000

# Processes relaunched when a named session is restored. Empty disables relaunch.
snapshot.restore_processes = vi,vim,nvim,emacs,man,less,more,tail,top,htop,btop,claude,codex,pi,opencode

# Optional right bar anchors: commands run on the daemon host. Empty disables an anchor.
bar.top-right =
bar.bottom-right =
bar.interval = 5s
# Fill the top and bottom bars with the theme surface; off keeps the terminal background.
bar.background = on

# Command palette codes: 2-3 letters or digits.
code.new-tab = CNT
code.new-session = CNS
code.create-ephemeral-session = CES
code.close-tab = CLT
code.split-right = SPR
code.split-left = SPL
code.split-up = SPU
code.split-down = SPD
code.consume-or-expel-pane-left = MPL
code.consume-or-expel-pane-right = MPR
code.stack-pane = STP
code.toggle-stack = TFS
code.close-pane = CFP
code.focus-pane-left = FPL
code.focus-pane-right = FPR
code.focus-pane-up = FPU
code.focus-pane-down = FPD
code.resize-pane = RSZ
code.grow-pane-width = GPW
code.shrink-pane-width = SPW
code.grow-pane-height = GPH
code.shrink-pane-height = SPH
code.equalize-panes = EQP
code.move-pane = MFP
code.move-tab = MAT
code.next-tab = NXT
code.previous-tab = PVT
code.back-session = BCK
code.jump-recent-session = JRS
code.session-picker = SSP
code.visual-mode = VIS
code.toggle-floating-pane = TFP
code.rename-session = RNS
code.rename-tab = RNT
code.toggle-mark = MRK
code.jump-mark = JMK
code.edit-mark = EMN
code.detach = DET
code.notifications = NTC
code.yank-last-notification = YLN
```

## Scrollback

| Key | Range | Default | Zero means |
|---|---|---|---|
| `scrollback.megabytes` | 0–4096 MB | 50 | no history |
| `scrollback.lines` | 0–1,000,000 | 10,000 | no line limit, bytes only |

- Limits are per pane, including hidden floating panes.
- They count uncompressed history, not process memory.
- A reload applies to existing panes right away. Lowering a limit drops the oldest rows.
- Idle panes compress old history in the background. This saves memory but does not raise the limit.

## Agent activity

With `agents.activity = on` (default), vev detects agent CLIs running in a pane and shows their state in the tab's attention cell:

| State | Cell |
|---|---|
| Waiting for you (permission or question) | bell while it lasts; the bell is raised once per prompt |
| Working | spinner |
| Finished a turn you have not seen | bell-check until a focused client draws the agent's pane |
| Idle | nothing |

- The cell shows one state, by priority: a bell or a waiting agent, then a finished agent, then a working agent. A tab with several agent panes and a session entry with several agent tabs follow the same order, so a finished agent shows even while another one works. The tab you are viewing does not show a finished agent it draws: it shows the spinner while another of its agents works, and nothing otherwise. A finished agent in a hidden floating pane or a collapsed stack member shows until the pane is drawn.
- The bell-check uses the terminal's ANSI green (bright green when green is too dark against the bar). 16-color terminals use ANSI green in bold; monochrome terminals pulse in bold only. With `theme.palette = off`, `theme = dark`, or `theme = light`, it uses the text color of its tab or session entry. Pickers show it without animation, in the terminal's ANSI green; the selected row and monochrome terminals use the row style.
- `jump-attention` (Alt+a) reaches waiting agents through their bell and, once no bell is left, finished agents in this daemon's sessions, oldest first.
- The status bar and the session picker show these states for sessions on every connected host. A host that cannot be reached shows no agent state. In the status bar, a session this client never visited appears only when its agent waits for you or has finished, or when it rings.
- Detection reads the bottom of the screen and the terminal title. It is best effort.
- Once an agent is detected, its terminal bell (agents ring one at the end of a turn) waits until the turn ends. A turn that finishes with Done (shown, or already seen in the tab you are viewing) or a bell rung while the agent waits for an answer raises no extra attention. A turn that ends without Done, such as a short one, rings the bell, and so does a later bell. A bell rung while the agent is still starting, before detection, still shows. Notifications and progress reports still raise attention.
- `off` stops detection and clears the glyphs; bells from every pane show again.
- Pickers read `agents.*` when the client starts. The bars follow a live reload.

`agents.spinner` takes a preset or custom frames separated by spaces:

| Preset | Frames |
|---|---|
| `circle` | Nerd Font circle slices `nf-md-circle_slice_1` to `_8` (U+F0A9E–U+F0AA5) |
| `jump` | `⢄ ⢂ ⢁ ⡁ ⡈ ⡐ ⡠` |
| `minidot` | `⠋ ⠙ ⠹ ⠸ ⠼ ⠴ ⠦ ⠧ ⠇ ⠏` |
| `dot` | `⣾ ⣽ ⣻ ⢿ ⡿ ⣟ ⣯ ⣷` |
| `line` (default) | `\| / - \` |
| `hamburger` | `☱ ☲ ☴ ☲` |
| `star` | `✶ ✸ ✹ ✺ ✹ ✷` |
| `off` | no spinner; the bell and bell-check still show |

Custom frames take 2–32 frames, each one character exactly one cell wide, for example `agents.spinner = ◐ ◓ ◑ ◒`. Without `agents.spinner`, or with an invalid value (which logs a warning), the spinner is `line`, whatever `ui.glyphs` is. Frames advance every 120 ms.

## Tab marks

Alt+m marks the current tab and asks for an optional note and color: Tab and Shift+Tab cycle the color row, Enter saves, Escape cancels. Alt+m on a marked tab removes the mark. Use `EMN` in the palette to edit its note or color.

The first color, `theme color`, is the default: the flag follows the entry's title color. The others are the terminal's ANSI red, green, yellow, blue, magenta, and cyan, so they render on truecolor, 256-color, 16-color, and Linux console terminals; the selected color's name is shown beside the row, and monochrome terminals draw every flag in the title color. A color that contrasts poorly with its entry is still drawn, never replaced by another color; flags on older recent entries fade like their text. On 16-color terminals the active tab's flag keeps its reverse-video colors.

The mark has its own cell beside activity on the tab and the session's recent entry in the bottom bar, and appears uncolored in pickers and the palette. A session's recent entry uses the most recently chosen color among its marked tabs. `vev ls` adds `marked` and the color name to STATE, and a `"marked"` boolean and a `"mark_color"` string (omitted when uncolored) to JSON. Arriving on a marked tab shows its non-empty note once, only to that attachment.

Alt+M jumps to the oldest marked tab, then cycles across this daemon's sessions, independently of `jump-attention`. Marks are kept in memory only and are lost when the daemon restarts. Remote session entries do not show marks.

## Status glyphs

`ui.glyphs` selects the glyphs of the attention bell, the Done bell-check, the mark, and the color swatch in the bars and pickers. Every glyph is one cell wide.

| Value | Bell | Done | Mark | Color swatch |
|---|---|---|---|---|
| `nerd` | Nerd Font bell | Nerd Font bell-check `nf-md-bell_check` (U+F11E5) | Nerd Font flag `nf-md-flag` (U+F023B) | `■` `·` |
| `unicode` | `•` | `✓` | `⚑` | `■` `·` |
| `ascii` | `!` | `*` | `#` | `#` `.` |

The Working spinner does not depend on this value; set it with `agents.spinner`.

- `auto` (default) uses `ascii` on the Linux console and other limited terminals (`TERM` of `linux`, `ansi`, `cons25`, `dumb`, `vt` followed by a digit such as `vt100`, or a monochrome name) and `nerd` everywhere else.
- Each client resolves its own set from its `TERM`, so a console client and a desktop client attached to the same session each see glyphs their terminal can draw.
- Bells and Done checks pulse together for two cycles (7.2 seconds) on a quiet desktop, then stay visible without redrawing. New notifications restart the pulse. On `ascii` the pulse blinks on and off.

## Ephemeral sessions

With `ephemeral.close-on-exit = on` (default), a numbered session is removed once its last client is gone for good:

- The client process ends (terminal closed, SIGHUP, or SIGTERM). The client tells the daemon on a best-effort basis; if that message is lost, the rule below applies.
- A client that lost its connection does not reconnect before the resume window (15 minutes) expires.

The session stays while any other client is attached. A detach (keybinding, palette, or picker switch) keeps it, and so does a network drop within the resume window. Named sessions are never affected. Set `off` to keep numbered sessions until you kill them.

Closing the terminal of a client running inside SSH also sends SIGHUP, so a dropped SSH connection removes the session. Use a named session for work you want to resume.

## Development environments

Set `VEV_ENV=<name>` to move every vev file into `.dev/<name>/` under the current directory. Use it to test a build without touching your real sessions.

```sh
VEV_ENV=dev go run .
VEV_ENV=dev go run . kill --sessions
rm -rf .dev/dev
```

- Name: up to 64 letters, digits, `.`, `_`, or `-`, starting with a letter or digit.
- The same name shares one daemon. Use different names to run builds side by side.
- Config, sessions, hosts, snapshots, and logs are isolated.
- If the socket path gets too long, sockets move to `/tmp/vev-<uid>-<hash>`. Everything else stays in `.dev/<name>/`.
- It is not a sandbox: pane processes see your real system.

## Remote hosts

```sh
vev host add user@host                    # add a host (QUIC, the default)
vev host add --transport ssh user@host    # add a host that uses SSH only
vev host rm user@host                     # remove it
vev host list                             # show hosts and their status
```

- `--transport quic|ssh` selects the carriage. `quic` (default) opens a direct QUIC connection bootstrapped over SSH; `ssh` carries everything over SSH, for networks that block UDP.
- A host keeps the transport it was added with. To change it, run `vev host rm` and then `vev host add` again; adding it with a different transport is refused.
- The broker stores hosts in `~/.local/state/vev/broker/state/state.json`.
- Hosts connect over SSH, so your SSH config (aliases, keys) applies.
- Remote sessions appear as `session@host` in `vev ls --all` and in the picker.

### Warm remote transports

After you leave a remote, vev keeps its connection open for a while. Going back is then instant: no new SSH login or QUIC handshake.

Configure this in `~/.config/vev/broker.json`. The file is created on first use and read when the broker starts.

```json
{
  "marker": "vev.broker.offline/v1",
  "registrations": [],
  "warmTransports": 8,
  "warmIdleTimeout": "off"
}
```

- `warmTransports`: how many idle connections to keep (0–64, default 8). The oldest one closes first. `0` disables it.
- `warmIdleTimeout`: close an idle connection after this long, such as `5m` (max `24h`). Default `off`: no time limit.

Warm connections never keep the broker running. Each open QUIC connection, warm ones included, sends a small keepalive every 2 seconds so mobile and NAT paths stay open; on battery, set `warmIdleTimeout` to close idle ones.

## Logs and durable state

| What | Where |
|---|---|
| Logs (JSON lines, e.g. `vev-daemon.log`) | `~/.local/state/vev/` |
| Sessions and snapshots | `~/.local/state/vev/` |
| Broker hosts and logs | `~/.local/state/vev/broker/` |
| Socket and lock | `$XDG_RUNTIME_DIR/vev/` |

`$XDG_STATE_HOME` is respected. Set `VEV_LOG=debug|warn|error` to change the log level (default `info`).

If the daemon refuses to start because its session data is broken, do not edit the files. See [durable session recovery](durable-session-recovery.md).

## Theme

| Setting | Effect |
|---|---|
| `theme = auto` | Follow your terminal's colors and light/dark mode. |
| `theme = dark` / `light` | Neutral built-in colors. Ignores palette accents; explicit RGB accents still apply. |
| `theme.palette = off` | Neutral colors, no palette accent (explicit RGB still applies). |
| `theme.accent = auto` | Pick an accent from your terminal's ANSI colors (blue if unsure). |
| `theme.accent = 0`–`15` | Use exactly that ANSI color as the accent. |
| `theme.accent = rgb:74e7d4` | Use an explicit six-digit sRGB hex accent (hex digits are case-insensitive). |
| `bar.background = off` | Keep the terminal background behind the top and bottom bars (useful with a transparent terminal). Tabs and recent sessions keep their colors. No effect on 16-color and mono terminals, where bars already use it. |

- vev only colors its own UI (bars, borders, palette). Pane content keeps its colors, but inactive panes and the background of a popup fade. On truecolor and 256-color terminals the fade uses the colors your terminal reports, whatever the theme settings. On 16-color and monochrome terminals the background of a popup turns faint and inactive panes do not fade.
- Tinted backgrounds need a truecolor or 256-color terminal. On 16-color and monochrome terminals vev uses bold, reverse, and faint instead. See [terminal colors](terminal.md#colors).
- `terminal.colors` forces the color mode of your terminal (`auto`, `truecolor`, `256`, `16`, `mono`). `VEV_COLORS` overrides it. See [terminal colors](terminal.md#colors).
- vev follows light/dark switches your terminal reports. It cannot see palette changes the terminal does not report.

### Generated theme files

Add this to your main config:

```conf
include ~/.config/vev/noctalia.conf
```

Have Noctalia generate the included file with, for example:

```conf
theme.accent = rgb:74e7d4
```

No post-hook command or signal is needed: the existing config watcher also
watches included files, including atomic replacements and files created later.
Do not send SIGHUP (attached clients use it to detach).

Includes are inserted in place: later assignments win. Paths support `~/`,
absolute paths, and paths relative to the containing config file. Double-quoted
paths are supported. Missing files are silently skipped. Includes are one level only: directives inside included files are skipped with
a warning. At most 16 include directives in the main file are processed; further
directives warn and are skipped. Each file retains the existing size limit.
Warnings identify the original file and line.
`#` retains its existing comment meaning; use `rgb:` rather than `#rrggbb`.
Explicit RGB bypasses automatic accent eligibility, like an explicit slot;
chrome still uses the existing contrast-safe ramp. Without semantic foreground
or background colors it uses an indexed fallback. ANSI16 uses the nearest known
palette slot (blue slot 4 if none is known); monochrome uses attributes only.

## Bindings

Valid keys: `alt+<char>`, `alt+space`, `alt+left/right/up/down`, `alt+1` to `alt+9`.

- Setting an action replaces all its default keys. For example, setting `focus-pane-left` removes Alt+Left too.
- Tab switching works with AZERTY and other layouts without extra config.
- Ctrl+1 to Ctrl+9 (recent sessions) are fixed and not rebindable. Turn them off with `keyboard.kitty-protocol = off`.
- `alt+[` is not supported: terminals use it for escape sequences.
- Cmd/Super is not supported. Map it in your terminal to `ESC` + a character, then bind `alt+<char>` in vev.

## Pane consume or expel

Moves the focused pane between columns, like the Niri window manager. It has no default key: use palette codes `MPL` / `MPR`, or bind `consume-or-expel-pane-left/right`.

- A pane alone in its column joins the column next to it.
- A pane sharing a column leaves it and becomes its own column.
- Works only with column layouts. Nested mixed splits are not supported.

## Navigation overflow

Both are `off` by default.

- `nav.overflow-tabs = on`: Alt+h/l at the edge of the tab moves to the next tab.
- `nav.overflow-sessions = on`: Alt+k/j at the edge moves to the next session (alphabetical).

No wrap-around. Only keyboard focus overflows, never the mouse or floating panes.

## Copy mode

Scroll up with the mouse to enter. Scroll back to the bottom to leave.

| Key | Action |
|---|---|
| `h` `j` `k` `l` | move |
| `w` `b` `e` | word motions |
| `v` or Space | start selection |
| `y` or Enter | copy |

With the mouse: drag to select, double-click to select a word.

```ini
# Unicode whitespace always separates words.
# The default is " -_@".
copy.word-separators = " -_@"
# Disable animated wheel scrolling (default: off).
copy.reduce-motion = off
```

- `copy.word-separators = ""` uses only whitespace.
- `copy.reduce-motion = on` scrolls three rows per wheel step, without animation.

## Responsive overlays

Below 80 columns, popups (palette, picker, floating terminal, prompts) become full-width drawers at the bottom of the screen. The background dims while a popup is open.

## Palette anchor

- Default: centered.
- `palette.anchor = auto`: bottom bar from 80 to 95 columns, right-side rail from 96 columns.
- Any other value places it at that spot. Below 80 columns it is always a bottom drawer.

## Floating terminal

- `floating.command` runs through your shell. Changes apply on the next launch.
- Below 80 columns, the terminal takes the full width and keeps `floating.height`.
- Floating terminals are not restored after a daemon restart.
- Each session keeps one pre-started shell ready. The first tab that opens its floating terminal takes it, and the session starts the next one in the background. A shell started in another directory is replaced by a fresh one in the tab's directory.

## Bar anchors

`bar.top-right` and `bar.bottom-right` show the output of a command in the bar. Both are off by default.

- The command runs on the daemon host every `bar.interval` (minimum `1s`), with the same environment as your panes.
- vev shows the first line of output, without colors. On failure it keeps the last good value.
- Scripts receive `VEV_ANCHOR`, `VEV_SESSION`, `VEV_TAB`, `VEV_PANE`, `VEV_PANE_CWD`, `VEV_COLS`, and `VEV_CLIENT_PID`.
- `VEV_CLIENT_PID` is the PID of a local attached client, so a script can find the terminal window and monitor showing the bar. With several clients attached, it is the one whose terminal has focus, else the first local one. It is empty when only remote clients (SSH or another machine) are attached, since their process lives elsewhere.
- Failures are logged with the exit code and stderr. Exit 127 means "command not found".

Release installs ship two example scripts: `vev-bar-top-right` and `vev-bar-bottom-right`. Under the NeferWL compositor, the first one also shows the client's monitor and workspaces (`DP-2 [x][ ][ ]`); set `bar.interval = 1s` to follow workspace changes. The second one runs `git status` on every refresh; raise the interval on large repositories.
