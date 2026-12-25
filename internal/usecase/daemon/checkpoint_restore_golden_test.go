package daemon

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	snapcodec "bnema.dev/libnefer/mux/snapshot"
	snapshotstore "bnema.dev/libnefer/mux/snapshot/store"
	renderer "bnema.dev/libnefer/vt/ansi"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	recoveryusecase "bnema.dev/vev/internal/usecase/recovery"
)

// goldenRestored describes the session that the generations of goldenSteps
// restore to.
const goldenRestored = "testdata/checkpoint-restored.golden"

func goldenRecord(ref domain.CheckpointRef) domain.CatalogueRecord {
	return domain.CatalogueRecord{Name: goldenSessionName, IncarnationID: goldenIncarnation, Cwd: "/demo", CreatedAt: 1_700_000_000, Committed: &ref}
}

// restoreAndDescribe starts a daemon over the repository and renders the
// session it brings back.
func restoreAndDescribe(t *testing.T, store *snapshotstore.Repository, ref domain.CheckpointRef) string {
	t.Helper()
	var mu sync.Mutex
	var releases []func()
	started := map[string]string{}     // by pane stable ID
	writes := map[string]chan []byte{} // the same
	factory := portsmocks.NewMockPTYFactory(t)
	factory.EXPECT().Open(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, _ []string, env []string, dir string, geometry domain.Geometry) (ports.PTY, error) {
			mu.Lock()
			defer mu.Unlock()
			id := ""
			for _, entry := range env {
				if value, ok := strings.CutPrefix(entry, "VEV="); ok {
					_, id, _ = strings.Cut(value, ",pane=")
				}
			}
			channel := make(chan []byte, 4)
			pty, release := newBlockingPTYWithWrites(t, channel)
			writes[id] = channel
			releases = append(releases, release)
			started[id] = fmt.Sprintf("dir=%q pty=%dx%d", dir, geometry.Size.Cols, geometry.Size.Rows)
			return pty, nil
		})

	record := goldenRecord(ref)
	catalogue, state := newRecoveryCatalogueMock(t, []domain.CatalogueRecord{record})
	repository := newSnapshotRepositoryMock(t, func(m *portsmocks.MockSnapshotRepository) {
		m.EXPECT().LoadCheckpoint(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(store.LoadCheckpoint).Maybe()
		m.EXPECT().ReconcileCheckpoint(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(store.ReconcileCheckpoint).Maybe()
	})
	d := newTestDaemon(t, factory, newStubClock(t))
	WithCatalogue(catalogue, []domain.CatalogueRecord{record})(d)
	WithSnapshotRepository(repository)(d)
	WithRecoveryCoordinator(recoveryusecase.NewCoordinator(catalogue, repository, nil))(d)

	d.restoreIncrementalSnapshots(t.Context())
	synctest.Wait()

	d.mu.Lock()
	sess := d.findByNameLocked(goldenSessionName)
	d.mu.Unlock()
	restored, _, err := state.Record(goldenSessionName)
	require.NoError(t, err)
	require.Empty(t, restored.DegradedReason)
	require.NotNil(t, sess)
	// A released PTY reads as an exited shell, which removes its pane.
	t.Cleanup(func() {
		for _, release := range releases {
			release()
		}
		d.sessWg.Wait()
	})
	for id, channel := range writes {
		for len(channel) > 0 {
			started[id] += fmt.Sprintf(" input=%q", <-channel)
		}
	}

	var out strings.Builder
	// The session directory is that of the first pane listed by the manifest,
	// whichever it is: capture lists the panes of a split in no fixed order.
	generation, err := store.LoadCheckpoint(t.Context(), goldenIncarnation, goldenSessionName, ref)
	require.NoError(t, err)
	manifest, err := snapcodec.UnmarshalManifest(generation.Manifest)
	require.NoError(t, err)
	require.Equal(t, manifest.Tabs[0].Panes[0].Cwd, sess.cwd)
	fmt.Fprintf(&out, "name=%q created=%d incarnation=%s published=%d\n", sess.name, sess.createdAt, sess.incarnation, sess.snapshotPublishedGeneration)
	for _, tb := range sess.tabs {
		fmt.Fprintf(&out, "tab id=%q size=%dx%d next=%d focus=%q tree=%s\n", tb.stableID, tb.size.Cols, tb.size.Rows, tb.nextPaneID, tb.tree.Focus, describeNode(tb.tree.Root))
		ids := slices.Sorted(maps.Keys(tb.panes))
		for _, id := range ids {
			p := tb.panes[id]
			fmt.Fprintf(&out, " pane id=%q stable=%q %s\n", p.id, p.stableID, started[p.stableID])
			describeHistory(&out, p)
		}
	}
	return out.String()
}

// describeHistory lists each row with its identity, its wrapping and its cells,
// grouped by style.
func describeHistory(out *strings.Builder, p *pane) {
	p.mu.Lock()
	defer p.mu.Unlock()
	view := p.history.View()
	for y := range view.Len() {
		bound := view.Bound(y)
		fmt.Fprintf(out, "  row=%d end=%d soft=%t", view.RowID(y), bound.End, bound.Soft)
		row := view.Row(y)
		for x := 0; x < len(row); {
			style, text := row[x].Style, []rune(nil)
			for ; x < len(row) && row[x].Style.Canonical() == style.Canonical(); x++ {
				if row[x].Continuation {
					text = append(text, '>')
				} else {
					text = append(text, row[x].Rune)
				}
			}
			fmt.Fprintf(out, " [%s]%q", describeStyle(style.Canonical()), string(text))
		}
		out.WriteString("\n")
	}
}

// describeStyle names what differs from the default style.
func describeStyle(s renderer.Style) string {
	def := renderer.DefaultStyle()
	var parts []string
	add := func(set bool, format string, args ...any) {
		if set {
			parts = append(parts, fmt.Sprintf(format, args...))
		}
	}
	add(s.Bold, "bold")
	add(s.Italic, "italic")
	add(s.Inverse, "inverse")
	add(s.Attrs != 0, "attrs=%d", s.Attrs)
	add(!s.HasForegroundRGB && s.Foreground != def.Foreground, "fg=%d", s.Foreground)
	add(!s.HasBackgroundRGB && s.Background != def.Background, "bg=%d", s.Background)
	add(s.HasForegroundRGB, "fgrgb=%v", s.ForegroundRGB)
	add(s.HasBackgroundRGB, "bgrgb=%v", s.BackgroundRGB)
	add(s.UnderlineStyle != 0, "underline=%d", s.UnderlineStyle)
	return strings.Join(parts, ",")
}

// restoreWith runs the startup restore of the golden record over what load
// returns, and gives back the record and the daemon log.
func restoreWith(t *testing.T, ref domain.CheckpointRef, load func(context.CancelFunc) (snapcodec.Generation, error)) (domain.CatalogueRecord, string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	record := goldenRecord(ref)
	catalogue, state := newRecoveryCatalogueMock(t, []domain.CatalogueRecord{record})
	repository := newSnapshotRepositoryMock(t, func(m *portsmocks.MockSnapshotRepository) {
		m.EXPECT().LoadCheckpoint(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(context.Context, domain.IncarnationID, string, ports.CheckpointRef) (snapcodec.Generation, error) {
				return load(cancel)
			}).Once()
	})
	d := newTestDaemon(t, portsmocks.NewMockPTYFactory(t), newStubClock(t))
	var logged bytes.Buffer
	d.log = slog.New(slog.NewTextHandler(&logged, nil))
	WithCatalogue(catalogue, []domain.CatalogueRecord{record})(d)
	WithSnapshotRepository(repository)(d)
	WithRecoveryCoordinator(recoveryusecase.NewCoordinator(catalogue, repository, rand.Reader))(d)
	WithTransientLoadError(snapshotstore.Transient)(d)

	d.restoreIncrementalSnapshots(ctx)

	got, _, err := state.Record(goldenSessionName)
	require.NoError(t, err)
	return got, logged.String()
}

// The load is not repeated in either case: the two kinds differ by the reason
// recorded on the broken session.
func TestRestoreLoadErrorReasons(t *testing.T) {
	const (
		retryable   = "checkpoint load failed"
		lasting     = "checkpoint validation failed"
		interrupted = "restore interrupted"
	)
	file := func(errno syscall.Errno) error {
		return fmt.Errorf("load: %w", &fs.PathError{Op: "open", Path: "x", Err: errno})
	}
	for _, tt := range []struct {
		name string
		err  error
		want string
	}{
		{"no space", file(syscall.ENOSPC), retryable},
		{"no memory", file(syscall.ENOMEM), retryable},
		{"too many files", file(syscall.EMFILE), retryable},
		{"file table full", file(syscall.ENFILE), retryable},
		{"quota", file(syscall.EDQUOT), retryable},
		{"temporary", file(syscall.EINTR), retryable},
		{"deadline of a read", os.ErrDeadlineExceeded, retryable},
		{"version among other causes", errors.Join(snapcodec.ErrBadVersion, syscall.ENOSPC), retryable},
		{"missing file", file(syscall.ENOENT), lasting},
		{"permission", file(syscall.EACCES), lasting},
		{"damaged", snapcodec.ErrBadCRC, lasting},
		{"plain", errors.New("invalid object"), lasting},
		{"cancelled during the load", context.Canceled, interrupted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ref := domain.CheckpointRef{Generation: 3, ManifestDigest: [32]byte{1}}
			record, _ := restoreWith(t, ref, func(cancel context.CancelFunc) (snapcodec.Generation, error) {
				if tt.want == interrupted {
					cancel()
				}
				return snapcodec.Generation{}, tt.err
			})
			require.Equal(t, tt.want, record.DegradedReason)
			require.Equal(t, &ref, record.Committed)
			require.Equal(t, goldenIncarnation, record.IncarnationID)
		})
	}
}

// A manifest of another version replaces the incarnation instead of breaking it.
func TestRestoreLoadOfOtherVersionResets(t *testing.T) {
	ref := domain.CheckpointRef{Generation: 3, ManifestDigest: [32]byte{1}}
	record, _ := restoreWith(t, ref, func(context.CancelFunc) (snapcodec.Generation, error) {
		return snapcodec.Generation{}, fmt.Errorf("invalid manifest: %w", snapcodec.ErrBadVersion)
	})
	require.Empty(t, record.DegradedReason)
	require.Nil(t, record.Committed)
	require.NotEqual(t, goldenIncarnation, record.IncarnationID)
}

// firstPane edits the manifest of g.
func firstPane(t *testing.T, g *snapcodec.Generation, edit func(*snapcodec.Manifest, *snapcodec.ManifestPane)) {
	t.Helper()
	m, err := snapcodec.UnmarshalManifest(g.Manifest)
	require.NoError(t, err)
	edit(&m, &m.Tabs[1].Panes[0])
	g.Manifest, err = snapcodec.MarshalManifest(m)
	require.NoError(t, err)
}

// A loaded generation that does not decode is lasting, and says why in the log.
func TestRestoreRejectsInconsistentGeneration(t *testing.T) {
	for _, tt := range []struct {
		name   string
		damage func(*testing.T, *snapcodec.Generation)
		want   string
	}{
		{"missing object", func(t *testing.T, g *snapcodec.Generation) {
			firstPane(t, g, func(_ *snapcodec.Manifest, p *snapcodec.ManifestPane) { delete(g.Objects, p.Tail.Digest) })
		}, "snapshot: missing object"},
		{"object size", func(t *testing.T, g *snapcodec.Generation) {
			firstPane(t, g, func(_ *snapcodec.Manifest, p *snapcodec.ManifestPane) { p.Transcript.Size++ })
		}, "snapshot: object size mismatch"},
		{"damaged object", func(t *testing.T, g *snapcodec.Generation) {
			firstPane(t, g, func(_ *snapcodec.Manifest, p *snapcodec.ManifestPane) {
				g.Objects[p.Tail.Digest] = make([]byte, p.Tail.Size)
			})
		}, "snapshot: invalid object"},
		{"other name", func(t *testing.T, g *snapcodec.Generation) {
			firstPane(t, g, func(m *snapcodec.Manifest, _ *snapcodec.ManifestPane) { m.Name = "other" })
		}, "snapshot: generation identity mismatch"},
		{"other generation", func(t *testing.T, g *snapcodec.Generation) { g.Generation++ }, "snapshot: generation identity mismatch"},
		{"damaged manifest", func(t *testing.T, g *snapcodec.Generation) { g.Manifest = g.Manifest[:len(g.Manifest)-1] }, "snapshot: payload too short"},
		// Each payload is under the budget of one generation, the two are not.
		{"payloads over the budget", func(t *testing.T, g *snapcodec.Generation) {
			payload := make([]byte, snapcodec.MaxGenerationPayloadBytes/2)
			tail, err := snapcodec.MarshalObject(snapcodec.HistoryTail, payload)
			require.NoError(t, err)
			transcript, err := snapcodec.MarshalObject(snapcodec.RecoveryTranscript, payload)
			require.NoError(t, err)
			g.Objects[tail.Digest], g.Objects[transcript.Digest] = tail.Data, transcript.Data
			firstPane(t, g, func(_ *snapcodec.Manifest, p *snapcodec.ManifestPane) {
				p.Tail = snapcodec.ObjectRef{Kind: snapcodec.HistoryTail, Digest: tail.Digest, Size: uint32(len(tail.Data))}
				p.Transcript = snapcodec.ObjectRef{Kind: snapcodec.RecoveryTranscript, Digest: transcript.Digest, Size: uint32(len(transcript.Data))}
			})
		}, "snapshot: generation payload too large"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tabs, panes, inspector := goldenContent(t)
				rig := newCheckpointRig(t, tabs, inspector)
				goldenSteps(t, panes)[0]()
				_, err := rig.checkpoint(t)
				require.NoError(t, err)
				ref := *rig.committed(t)
				generation, err := rig.store.LoadCheckpoint(t.Context(), goldenIncarnation, goldenSessionName, ref)
				require.NoError(t, err)
				tt.damage(t, &generation)

				record, logged := restoreWith(t, ref, func(context.CancelFunc) (snapcodec.Generation, error) { return generation, nil })

				require.Equal(t, "checkpoint validation failed", record.DegradedReason)
				require.Contains(t, logged, "reason_code=decode-failed")
				require.Contains(t, logged, tt.want)
			})
		})
	}
}
