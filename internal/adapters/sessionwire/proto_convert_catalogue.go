package sessionwire

import (
	"math"
	"time"

	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/wire"
)

func catalogueWatchToWire(message protocol.CatalogueWatch) (*wire.CatalogueWatch, error) {
	if err := protocol.ValidateCatalogueWatch(message); err != nil {
		return nil, err
	}
	return &wire.CatalogueWatch{MinIntervalMs: uint32(message.MinInterval / time.Millisecond)}, nil
}

func catalogueWatchFromWire(message *wire.CatalogueWatch) (protocol.CatalogueWatch, error) {
	interval := message.GetMinIntervalMs()
	if message == nil || uint64(interval) > uint64(math.MaxInt64/int64(time.Millisecond)) {
		return protocol.CatalogueWatch{}, protocol.ErrInvalidCatalogueWatch
	}
	watch := protocol.CatalogueWatch{MinInterval: time.Duration(interval) * time.Millisecond}
	if err := protocol.ValidateCatalogueWatch(watch); err != nil {
		return protocol.CatalogueWatch{}, err
	}
	return watch, nil
}

func catalogueUpdateToWire(message protocol.CatalogueUpdate) (*wire.CatalogueUpdate, error) {
	if err := protocol.ValidateCatalogueUpdate(message); err != nil {
		return nil, err
	}
	return &wire.CatalogueUpdate{Catalog: message.Catalog}, nil
}

func catalogueUpdateFromWire(message *wire.CatalogueUpdate) (protocol.CatalogueUpdate, error) {
	update := protocol.CatalogueUpdate{Catalog: message.GetCatalog()}
	if err := protocol.ValidateCatalogueUpdate(update); err != nil {
		return protocol.CatalogueUpdate{}, err
	}
	return update, nil
}
