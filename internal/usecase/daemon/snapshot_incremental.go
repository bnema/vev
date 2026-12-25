package daemon

import (
	"fmt"

	snapcodec "bnema.dev/libnefer/mux/snapshot"
	"bnema.dev/vev/internal/domain"
)

// checkpointEncoder returns the encoder of the session, which remembers the
// sealed history of its last recorded checkpoint.
func (sess *session) checkpointEncoder() *snapcodec.Encoder {
	sess.snapshotMu.Lock()
	defer sess.snapshotMu.Unlock()
	if sess.snapshotEncoder == nil {
		sess.snapshotEncoder = &snapcodec.Encoder{}
	}
	return sess.snapshotEncoder
}

// incrementalPublication converts one immutable capture into complete VEVO
// objects plus its VEVM manifest. Encoding runs after pane locks are released.
// The capture keeps the build, to commit once the checkpoint is recorded.
func (d *Daemon) incrementalPublication(capture *snapshotCapture) (snapcodec.Publication, error) {
	if capture == nil || capture.session == nil || capture.name == "" {
		return snapcodec.Publication{}, fmt.Errorf("snapshot: empty capture")
	}
	build := capture.session.checkpointEncoder().Begin(capture.incarnation)
	manifest := snapcodec.Manifest{Generation: capture.generation, IncarnationID: capture.incarnation, ParentCheckpoint: capture.parentCheckpoint, Name: capture.name, CreatedAt: capture.createdAt, Active: capture.defaultTab, Tabs: make([]snapcodec.ManifestTab, 0, len(capture.tabs))}
	for _, tab := range capture.tabs {
		outTab := snapcodec.ManifestTab{StableID: tab.stableID, Cols: tab.cols, Rows: tab.rows, NextPaneID: tab.nextPaneID, Focus: tab.focus, Tree: tab.tree, Panes: make([]snapcodec.ManifestPane, 0, len(tab.panes))}
		for _, pane := range tab.panes {
			outPane := snapcodec.ManifestPane{ID: pane.id, StableID: pane.stableID, Cwd: pane.cwd, Process: pane.process}
			if err := build.Pane(&outPane, pane.terminal); err != nil {
				return snapcodec.Publication{}, err
			}
			outTab.Panes = append(outTab.Panes, outPane)
		}
		manifest.Tabs = append(manifest.Tabs, outTab)
	}
	encoded, err := snapcodec.MarshalManifest(manifest)
	if err != nil {
		return snapcodec.Publication{}, err
	}
	capture.build, capture.manifest = build, manifest
	capture.checkpoint = domain.CheckpointRef{Generation: capture.generation, ManifestDigest: snapcodec.ManifestDigest(encoded)}
	return snapcodec.Publication{IncarnationID: capture.incarnation, Name: capture.name, Generation: capture.generation, ParentCheckpoint: capture.parentCheckpoint, Manifest: encoded, Objects: build.Objects(manifest)}, nil
}
