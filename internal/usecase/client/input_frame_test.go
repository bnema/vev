package client

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

// TestPumpDropsDiscardedInput drives the reader's own steps: reads completed
// while discarding are dropped with the sequence or paste they leave open, and
// everything after that is published unchanged.
func TestPumpDropsDiscardedInput(t *testing.T) {
	for _, tt := range []struct {
		name string
		// before is read before discarding starts, during while it is on, and
		// after once it stopped.
		before, during, after []string
		kitty                 bool
		want                  string
	}{
		{name: "plain keys", during: []string{"rm"}, after: []string{"ls"}, want: "ls"},
		{name: "nothing typed", after: []string{"\x1b[A"}, want: "\x1b[A"},
		{name: "a finished sequence", during: []string{"\x1b[A"}, after: []string{"\x1b[B"}, want: "\x1b[B"},
		{name: "a split sequence", during: []string{"\x1b[1"}, after: []string{";5", "Als"}, want: "ls"},
		{name: "a split SS3 key", during: []string{"\x1bO"}, after: []string{"Pls"}, want: "ls"},
		{name: "a lone Escape", during: []string{"\x1b"}, after: []string{"ls"}, want: "ls"},
		{name: "a paste", during: []string{"\x1b[200~a"}, after: []string{"b\r", "c\x1b[20", "1~ls"}, want: "ls"},
		{name: "a paste opened before", before: []string{"\x1b[200~a"}, after: []string{"b\x1b[201~ls"}, want: "\x1b[200~als"},
		{name: "a paste marker split at the boundary", during: []string{"\x1b[200"}, after: []string{"~rm\x1b[201~ls"}, want: "ls"},
		{name: "a split kitty key", kitty: true, during: []string{"\x1b[99;5:1"}, after: []string{"uls"}, want: "ls"},
		{name: "a later paste", during: []string{"x"}, after: []string{"\x1b[200~a\x1b[201~"}, want: "\x1b[200~a\x1b[201~"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pump := newTerminalInputPump(nil)
			if tt.kitty {
				pump.keys.enable()
			}
			var got []byte
			read := func(chunks []string) {
				for _, chunk := range chunks {
					data, _ := pump.keepTyped([]byte(chunk))
					got = append(got, data...)
				}
			}
			read(tt.before)
			pump.setDiscarding(true)
			read(tt.during)
			pump.setDiscarding(false)
			read(tt.after)
			require.Equal(t, tt.want, string(got))
		})
	}
}

// TestPumpDropsReadWaitingWhenDiscardStarts holds a completed read behind an
// unclaimed one while a discard starts and stops: it is still dropped.
func TestPumpDropsReadWaitingWhenDiscardStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := newAttachTestReader(t)
		pump := newTerminalInputPump(reader)
		defer pump.stop()
		pump.start()
		reader.push([]byte("one"))
		synctest.Wait()
		reader.push([]byte("two"))
		synctest.Wait()

		pump.setDiscarding(true)
		pump.setDiscarding(false)
		pump.dropUnclaimed()
		synctest.Wait()
		reader.push([]byte("three"))
		synctest.Wait()

		consumer, ok := pump.tryClaim()
		require.True(t, ok)
		got, ok := pump.take(t.Context(), consumer)
		require.True(t, ok)
		require.Equal(t, "three", string(got.data))
	})
}
