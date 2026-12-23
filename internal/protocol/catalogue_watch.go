package protocol

import (
	"errors"
	"time"
)

// CatalogueWatch is a client first message: the daemon answers with a stream
// of CatalogueUpdate documents, at most one per MinInterval, until the client
// closes the connection or sends anything else.
type CatalogueWatch struct {
	MinInterval time.Duration
}

// CatalogueUpdate carries one complete catalogue: the JSON document the
// remote-catalog command returns. The catalogue package owns its schema.
type CatalogueUpdate struct {
	Catalog []byte
}

// Watch bounds. The wire carries the interval in whole milliseconds.
const (
	CatalogueWatchMinInterval = 50 * time.Millisecond
	CatalogueWatchMaxInterval = 5 * time.Second
	// CatalogueWatchKeepalive is the longest a live watch stays silent: the
	// daemon then resends the current document, so a reader can detect a dead
	// link. Readers also judge a host's freshness by its last update, so it
	// stays below their freshness windows.
	CatalogueWatchKeepalive = 3 * time.Second
	// CatalogueUpdateMaxBytes bounds one catalogue document.
	CatalogueUpdateMaxBytes = 1 << 20
)

var (
	ErrInvalidCatalogueWatch  = errors.New("invalid catalogue watch")
	ErrInvalidCatalogueUpdate = errors.New("invalid catalogue update")
)

// ValidateCatalogueWatch accepts a whole millisecond interval inside the watch
// bounds.
func ValidateCatalogueWatch(watch CatalogueWatch) error {
	if watch.MinInterval < CatalogueWatchMinInterval || watch.MinInterval > CatalogueWatchMaxInterval ||
		watch.MinInterval%time.Millisecond != 0 {
		return ErrInvalidCatalogueWatch
	}
	return nil
}

// ValidateCatalogueUpdate accepts a nonempty document within bounds.
func ValidateCatalogueUpdate(update CatalogueUpdate) error {
	if len(update.Catalog) == 0 || len(update.Catalog) > CatalogueUpdateMaxBytes {
		return ErrInvalidCatalogueUpdate
	}
	return nil
}
