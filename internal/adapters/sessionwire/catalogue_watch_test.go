package sessionwire

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/wire"
)

func TestCatalogueWatchWire(t *testing.T) {
	message := protocol.CatalogueWatch{MinInterval: 200 * time.Millisecond}
	raw, err := EncodeClientMessage(message)
	require.NoError(t, err)
	// Field 35, one varint field: 200 milliseconds.
	require.Equal(t, []byte{0x9a, 0x02, 0x03, 0x08, 0xc8, 0x01}, raw)
	decoded, err := DecodeClientEnvelope(raw)
	require.NoError(t, err)
	require.Equal(t, message, decoded)
	require.Equal(t, protocol.DecodeMessageCatalogueWatch, ClientVariantKindForTest(raw))
	for size := range len(raw) {
		_, err := DecodeClientEnvelope(raw[:size])
		require.Error(t, err, "prefix[:%d]", size)
	}
	_, err = DecodeClientEnvelope(append(append([]byte(nil), raw...), 0xFF))
	require.Error(t, err)
	_, err = decodeServerEnvelopeWithin(raw, wire.AbsoluteEnvelopeLimit, defaultProtoCeilings().outputDataLimit)
	require.Error(t, err, "wrong direction")
}

func TestCatalogueWatchRejectsOutOfBoundsInterval(t *testing.T) {
	tests := []struct {
		name string
		ms   uint32
	}{
		{name: "zero"},
		{name: "below minimum", ms: 49},
		{name: "above maximum", ms: 5001},
		{name: "maximum uint32", ms: ^uint32(0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := catalogueWatchFromWire(&wire.CatalogueWatch{MinIntervalMs: tt.ms})
			require.ErrorIs(t, err, protocol.ErrInvalidCatalogueWatch)
			_, err = EncodeClientMessage(protocol.CatalogueWatch{MinInterval: time.Duration(tt.ms) * time.Millisecond})
			require.Error(t, err)
		})
	}
}

func TestCatalogueUpdateWire(t *testing.T) {
	ceilings := defaultProtoCeilings()
	tests := []struct {
		name    string
		size    int
		wantErr bool
	}{
		{name: "empty", wantErr: true},
		{name: "small", size: 2},
		// Above the 1 MiB control ceiling once framed.
		{name: "maximum", size: protocol.CatalogueUpdateMaxBytes},
		{name: "oversized", size: protocol.CatalogueUpdateMaxBytes + 1, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			message := protocol.CatalogueUpdate{Catalog: bytes.Repeat([]byte{'x'}, tt.size)}
			envelope, err := encodeProtoServer(message)
			if tt.wantErr {
				require.ErrorIs(t, err, protocol.ErrInvalidCatalogueUpdate)
				return
			}
			require.NoError(t, err)
			sent, err := sendEnvelopeWithin(envelope, ceilings)
			require.NoError(t, err)
			raw := sent.Payload
			decoded, err := decodeServerEnvelopeWithin(raw, ceilings.maxReceiveEnvelopeBytes, ceilings.outputDataLimit)
			require.NoError(t, err)
			require.Equal(t, message, decoded)
			for _, cut := range []int{0, 1, 2, len(raw) / 2, len(raw) - 1} {
				_, err := decodeServerEnvelopeWithin(raw[:cut], ceilings.maxReceiveEnvelopeBytes, ceilings.outputDataLimit)
				require.Error(t, err, "prefix[:%d]", cut)
			}
			_, err = decodeServerEnvelopeWithin(append(append([]byte(nil), raw...), 0xFF), ceilings.maxReceiveEnvelopeBytes, ceilings.outputDataLimit)
			require.Error(t, err)
			_, err = DecodeClientEnvelope(raw)
			require.Error(t, err, "wrong direction")
		})
	}
}
