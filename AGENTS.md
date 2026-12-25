# vev agent guide

## Project

vev is a Linux terminal multiplexer written in Go. It has a per-user daemon, a thin client, server-side rendering, and minimal socket/SSH diffs.

## Commands

```sh
go build -o vev .
make test
go test ./internal/usecase/daemon -race -run TestName
make lint
make mocks
go test ./internal/adapters/ipc ./internal/usecase/daemon -run '^$' -bench=. -benchmem
```

- Format with **goimports**.
- Install dev tools once with `go install golang.org/x/tools/cmd/goimports@latest` and `go install github.com/vektra/mockery/v3@v3.9.2`.
- Use Mockery v3 consistently across Go projects.
- `make test` runs `go test ./... -race`.
- `make lint` checks `goimports -l`, then `go vet`.
- Enable daemon pprof with `VEV_PPROF_ADDR=127.0.0.1:6060 vev --daemon`.
- Set `VEV_LOG=debug|warn|error` to change log verbosity (default info).
- Logs live in `$XDG_STATE_HOME/vev`, or `~/.local/state/vev` when unset.
- Use feature worktrees under `.worktrees/<branch-name>`. Remove the worktree once its branch is merged or abandoned (`git worktree remove <path>`).
- Create vev-owned private directories with `safedir.EnsurePrivate` (`bnema.dev/libnefer/mux/safedir`), not `os.MkdirAll`.

## Architecture rules

The exhaustive production matrix and separate test-import policy are enforced by `boundary_test.go`; package ownership is documented in `docs/architecture.md`.

- Production use cases import only `internal/ports`, semantic `internal/protocol` packages, `internal/domain`, approved sibling use cases, and the pure libraries `bnema.dev/libnefer/vt`, `bnema.dev/libnefer/mux/snapshot` (daemon and recovery only), `bnema.dev/libnefer/mux/agent`, `bnema.dev/libnefer/mux/fuzzy`, and `bnema.dev/libnefer/mux/layout`.
- Production use cases never import `internal/protocol/wire`, concrete adapters, `internal/app`, `internal/persist`, or `internal/platform`.
- `internal/ports` owns application seams, not codecs, raw frames, environment policy, or worker implementations.

Layer map:

- `main.go` → `internal/app`: CLI parsing, composition, daemon startup, and hidden subcommands.
- `internal/domain`: pure shared values and terminal capability policy. The pane layout tree comes from `bnema.dev/libnefer/mux/layout`, solved with the daemon's cell metrics. Incarnation IDs and checkpoint references are aliases of the types of `bnema.dev/libnefer/mux/snapshot`.
- `internal/protocol`: typed session messages; `protocol/catalogue` owns remote JSON schema; `protocol/wire` owns binary encoding and raw carriage contracts.
- `internal/ports`: typed application connections and infrastructure-facing use-case seams.
- `internal/adapters/sessionwire`: typed message ↔ raw frame adaptation.
- `internal/usecase/daemon`: sessions, tabs, panes, VT screens, renderer shadows, and daemon features.
- `internal/usecase/client`: raw-mode thin client; writes output bytes verbatim, except that it deletes all Kitty images before a new attachment's first frame and on return to the picker. On remote attachments it also mirrors them in a local VT screen for predictive echo.
- `internal/adapters`: IPC, SSH and QUIC carriage (over `bnema.dev/libnefer/mux`), PTY, terminal, clock, and observability implementations.

Before touching daemon teardown paths, read the lock-ordering notes at the top of `internal/usecase/daemon/client.go`.

## Ports and mocks

- Define application cross-layer interfaces in `internal/ports`; raw frame carriage interfaces live in `internal/protocol/wire`.
- Adapters implement ports and raw carriage contracts; use cases consume application connections through `internal/ports` and typed semantic values from `internal/protocol`, never raw carriage contracts.
- After changing a port, run `make mocks` and commit the generated updates.
- Time-dependent daemon code must use `ports.Clock`/`ports.Timer`, not direct wall-clock APIs.

## Tests

- Write Go tests as table-driven tests by default.
- Keep wire tests byte-for-byte and include truncated-prefix and trailing-garbage coverage.

### Test doubles (enforced by `testpolicy_test.go`)

- Use generated Mockery mocks (`portsmocks.MockX`, `wiremocks.MockX`) with `.EXPECT()` for every interface that has one. Do not write a hand-written fake, stub, or recorder for it.
- An interface a test needs to double that has no mock gets one: add it to `.mockery.yml`, run `make mocks`, and commit the output.
- Express blocking, signaling, or recording behavior with `RunAndReturn`/`Run` on the mock, not with a wrapper type.

### Time and concurrency (enforced by `testpolicy_test.go`)

- Run tests that involve timers, timeouts, goroutine coordination, or background work inside `synctest.Test`, and use `synctest.Wait()` to reach a quiescent point instead of waiting with deadlines.
- Never use `time.Sleep`, `require.Eventually`/`assert.Eventually`, or polling loops in tests.
- Inside a bubble, drive timers through `portsmocks.MockClock`/`MockTimer` or the real `time` package (the bubble fakes it); never through a hand-written clock.
- Real OS I/O (PTYs, sockets, pipes, `os/exec`) does not run durably inside a bubble. Keep it at the adapter edge, and test use cases against mocks.

## Wire protocol

Typed messages and negotiated version live in `internal/protocol`. Remote discovery JSON lives in `internal/protocol/catalogue`. Protobuf schemas, generated wire envelopes, strict scanning, encoded bounds, and raw carriage interfaces live in `internal/protocol/wire`; `internal/adapters/sessionwire` owns semantic conversion and Output compression. Shared stream framing lives in `bnema.dev/libnefer/mux/frame`.

- Stream frames are a 4-byte big-endian length followed by one complete serialized directional Protobuf envelope.
- Client and server directions are separate closed `oneof` unions in `internal/protocol/wire/schema/envelope.proto`.
- Every connection starts with the bounded preamble; magic, epoch, role, protocol version, and negotiated limits are validated before application messages.
- Version negotiation requires strict equality. Bump `internal/protocol.Version` for semantic or message layout changes; bump `wire.ProtocolEpoch` only for an intentional clean break.
- Generated `*.pb.go` files are never edited. Run `go tool buf generate` and `make protocol-check` after schema changes.

## Session flow

- Ephemeral numbered sessions survive detach while the daemon retains them, but are not persisted. With `ephemeral.close-on-exit` (default on) the daemon removes one when its last attachment ends definitively: a client `Detach{Closed}` (sent on SIGHUP/SIGTERM) or an expired park/suspension. Parked, parking, suspended, or live attachments keep it.
- Named sessions survive headless and persist across daemon restarts.
- The daemon starts on first use and survives an empty session registry: final session removal is not shutdown, so it can be reused; it ends only on an explicit shutdown request, `kill --all`, or process cancellation.
- A bulk purge (`kill --sessions`) takes a transient admission gate and bounds each phase with its own deadline: admission drain, stopped/broken sweep, and a shared live-teardown budget. A repository delete that ignores cancellation is detached behind an exact name/incarnation/created-time fence and reported as a typed failure instead of holding purge admission or control.
- A live unit whose teardown aborts before destructive ownership stays registered, and its snapshot-coordinator quarantine is rolled back so the surviving session resumes checkpoint scheduling and its attached clients are unfrozen.
- Each connection has a 15-second handshake budget from connect through the initial committed publication.
- Local and remote attach use the same typed `Hello`/`Welcome` session protocol. `sessionwire` translates typed traffic to Protobuf envelopes carried by IPC, QUIC, or SSH stdio.
- Remote attach bootstraps an authenticated direct QUIC connection by default; `vev host add --transport ssh <host>` explicitly selects an SSH-only carriage.
- A session owns shared PTYs, VT state, tabs, panes, PTY content geometry selected by the latest valid attachment claim, and ordered mutations. Each attachment owns its window/view, copy and overlay state, rendering/output state, and reconnect lifecycle; when the latest claimant detaches, the most recently claimed remaining attachment becomes authoritative.
- Command requests have a 10-second result deadline and are tracked per connection.
