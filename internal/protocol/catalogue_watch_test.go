package protocol

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestValidateCatalogueWatch(t *testing.T) {
	tests := []struct {
		name     string
		interval time.Duration
		valid    bool
	}{
		{name: "zero"},
		{name: "below minimum", interval: CatalogueWatchMinInterval - time.Millisecond},
		{name: "minimum", interval: CatalogueWatchMinInterval, valid: true},
		{name: "maximum", interval: CatalogueWatchMaxInterval, valid: true},
		{name: "above maximum", interval: CatalogueWatchMaxInterval + time.Millisecond},
		{name: "fraction of a millisecond", interval: CatalogueWatchMinInterval + time.Microsecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.valid, ValidateCatalogueWatch(CatalogueWatch{MinInterval: tt.interval}) == nil)
		})
	}
}

func TestValidateCatalogueUpdate(t *testing.T) {
	tests := []struct {
		name  string
		size  int
		valid bool
	}{
		{name: "empty"},
		{name: "one byte", size: 1, valid: true},
		{name: "maximum", size: CatalogueUpdateMaxBytes, valid: true},
		{name: "oversized", size: CatalogueUpdateMaxBytes + 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.valid, ValidateCatalogueUpdate(CatalogueUpdate{Catalog: make([]byte, tt.size)}) == nil)
		})
	}
}
