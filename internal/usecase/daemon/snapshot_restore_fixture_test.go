package daemon

import (
	"fmt"

	snapcodec "bnema.dev/libnefer/mux/snapshot"
	"bnema.dev/vev/internal/domain"
)

func acceptancePublication(snapshot checkpointSession) (snapcodec.Publication, error) {
	// acceptancePublication converts a restore fixture to repository form.
	incarnation := domain.IncarnationID{1}
	manifest := snapcodec.Manifest{Generation: 1, IncarnationID: incarnation, Name: snapshot.Name, CreatedAt: snapshot.CreatedAt, Active: snapshot.Active, Tabs: make([]snapcodec.ManifestTab, 0, len(snapshot.Tabs))}
	objects := make([]snapcodec.Object, 0)
	for _, tab := range snapshot.Tabs {
		outTab := snapcodec.ManifestTab{StableID: tab.StableID, Cols: tab.Cols, Rows: tab.Rows, NextPaneID: tab.NextPaneID, Focus: tab.Focus, Tree: tab.Tree, Panes: make([]snapcodec.ManifestPane, 0, len(tab.Panes))}
		for _, pane := range tab.Panes {
			outPane := snapcodec.ManifestPane{ID: pane.ID, StableID: pane.StableID, Cwd: pane.Cwd, Process: pane.Process}
			for i, payload := range pane.History.Sealed {
				object, err := snapcodec.MarshalObject(snapcodec.HistoryChunk, payload)
				if err != nil {
					return snapcodec.Publication{}, fmt.Errorf("snapshot fixture conversion: tab %q pane %q sealed chunk %d: marshal object: %w", tab.StableID, pane.ID, i, err)
				}
				outPane.Sealed = append(outPane.Sealed, fixtureRef(snapcodec.HistoryChunk, object))
				objects = append(objects, object)
			}
			tail, err := snapcodec.MarshalObject(snapcodec.HistoryTail, pane.History.Tail)
			if err != nil {
				return snapcodec.Publication{}, fmt.Errorf("snapshot fixture conversion: tab %q pane %q tail: marshal object: %w", tab.StableID, pane.ID, err)
			}
			transcript, err := snapcodec.MarshalObject(snapcodec.RecoveryTranscript, pane.History.Transcript)
			if err != nil {
				return snapcodec.Publication{}, fmt.Errorf("snapshot fixture conversion: tab %q pane %q recovery transcript: marshal object: %w", tab.StableID, pane.ID, err)
			}
			outPane.Tail, outPane.Transcript = fixtureRef(snapcodec.HistoryTail, tail), fixtureRef(snapcodec.RecoveryTranscript, transcript)
			objects = append(objects, tail, transcript)
			outTab.Panes = append(outTab.Panes, outPane)
		}
		manifest.Tabs = append(manifest.Tabs, outTab)
	}
	encoded, err := snapcodec.MarshalManifest(manifest)
	if err != nil {
		return snapcodec.Publication{}, fmt.Errorf("snapshot fixture conversion: marshal manifest: %w", err)
	}
	return snapcodec.Publication{IncarnationID: incarnation, Name: snapshot.Name, Generation: 1, Manifest: encoded, Objects: objects}, nil
}

func fixtureRef(kind snapcodec.ObjectKind, object snapcodec.Object) snapcodec.ObjectRef {
	return snapcodec.ObjectRef{Kind: kind, Digest: object.Digest, Size: uint32(len(object.Data))}
}
