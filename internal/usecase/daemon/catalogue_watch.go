package daemon

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
)

// catalogueRevalidate bounds how long a watch trusts its last document without
// a wake: it rebuilds to notice titles and any change without a hook.
const catalogueRevalidate = 2 * time.Second

// catalogueWatchers is the wake list of the live catalogue watches. The list
// is immutable and replaced under mu, so waking takes no lock.
type catalogueWatchers struct {
	mu   sync.Mutex
	list atomic.Pointer[[]chan struct{}]
}

func (w *catalogueWatchers) add() (wake chan struct{}, remove func()) {
	wake = make(chan struct{}, 1)
	update := func(edit func([]chan struct{}) []chan struct{}) {
		w.mu.Lock()
		defer w.mu.Unlock()
		var list []chan struct{}
		if current := w.list.Load(); current != nil {
			list = slices.Clone(*current)
		}
		list = edit(list)
		w.list.Store(&list)
	}
	update(func(list []chan struct{}) []chan struct{} { return append(list, wake) })
	return wake, func() {
		update(func(list []chan struct{}) []chan struct{} {
			return slices.DeleteFunc(list, func(other chan struct{}) bool { return other == wake })
		})
	}
}

// notifyCatalogue tells every catalogue watch that the catalogue may have
// changed. It never blocks and takes no lock, so it may be called with any
// daemon lock held, from any goroutine.
func (d *Daemon) notifyCatalogue() {
	if d == nil {
		return
	}
	list := d.catalogueWatchers.list.Load()
	if list == nil {
		return
	}
	for _, wake := range *list {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

// serveCatalogueWatch streams the catalogue until the client closes the
// connection or sends anything, the daemon shuts down, a send fails, or the
// catalogue cannot be built. It sends at once, then when the document changed,
// at most once per interval, and after CatalogueWatchKeepalive of silence.
// The reader reopens an ended stream.
func (d *Daemon) serveCatalogueWatch(tr ports.ServerConnection, watch protocol.CatalogueWatch) {
	if protocol.ValidateCatalogueWatch(watch) != nil {
		_ = d.boundedControlSend(tr, serverError(protocol.ErrInternal, "malformed catalogue watch"))
		_ = tr.Close()
		return
	}
	base := d.hardCtx
	if base == nil {
		base = context.Background()
	}
	ctx, cancel := context.WithCancel(base)
	defer cancel()
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		_, _ = tr.ReceiveClient()
		cancel()
	}()
	stopClose := context.AfterFunc(ctx, func() { _ = tr.Close() })
	defer func() {
		stopClose()
		_ = tr.Close()
		<-readerDone
	}()

	// Watch before the first build, so a change racing it still wakes.
	wake, remove := d.catalogueWatchers.add()
	defer remove()
	var (
		last      []byte
		sentAt    time.Time
		keepalive ports.Timer
	)
	defer func() {
		if keepalive != nil {
			keepalive.Stop()
		}
	}()
	for {
		document, err := d.remoteCatalogDocument()
		if err != nil {
			d.log.Warn("catalogue watch ended", "err", err)
			return
		}
		if ctx.Err() != nil {
			return
		}
		// Judged by the clock, not by which timer woke the loop: several may
		// expire at once.
		silent := keepalive != nil && d.clock.Now().Sub(sentAt) >= protocol.CatalogueWatchKeepalive
		if silent || !bytes.Equal(last, []byte(document)) {
			last = []byte(document)
			if err := d.boundedControlSend(tr, protocol.CatalogueUpdate{Catalog: last}); err != nil {
				return
			}
			if keepalive != nil {
				keepalive.Stop()
			}
			sentAt = d.clock.Now()
			keepalive = d.clock.NewTimer(protocol.CatalogueWatchKeepalive)
		}

		// A keepalive due during the spacing ends it: liveness wins over a
		// MinInterval longer than the keepalive.
		spacing := d.clock.NewTimer(watch.MinInterval)
		select {
		case <-ctx.Done():
			spacing.Stop()
			return
		case <-keepalive.C():
			spacing.Stop()
			continue
		case <-spacing.C():
		}
		revalidate := d.clock.NewTimer(catalogueRevalidate)
		select {
		case <-ctx.Done():
			revalidate.Stop()
			return
		case <-wake:
		case <-revalidate.C():
		case <-keepalive.C():
		}
		revalidate.Stop()
	}
}
