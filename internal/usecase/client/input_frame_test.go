package client

import (
	"testing"
	"testing/synctest"
	"time"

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
		// pause passes before after is read. A second one follows a key that
		// is still dropped.
		pause  time.Duration
		pauses int
		// stallBefore passes the safety delay before discarding starts.
		stallBefore bool
		want        string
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
		{name: "a lone Escape before a kitty terminal's key", kitty: true, before: []string{"\x1b[97;1u"}, during: []string{"\x1b"}, after: []string{"x"}, want: "ax"},
		{name: "a sequence cut by another", kitty: true, during: []string{"\x1b[1;"}, after: []string{"\x1b[Als"}, want: "\x1b[Als"},
		{name: "a paste whose end was lost", during: []string{"\x1b[200~rm"}, pause: pasteSafetyDelay, pauses: 2, after: []string{"l", "s"}, want: "ls"},
		{name: "a paste stalled on a slow link", during: []string{"\x1b[200~rm"}, pause: pasteSafetyDelay, after: []string{" -rf\r", "\x1b[201~ls"}, want: "ls"},
		{name: "a paste stalled before the discard", before: []string{"\x1b[200~a"}, stallBefore: true, during: []string{"b"}, after: []string{"c\r\x1b[201~ls"}, want: "\x1b[200~als"},
		{name: "a kitty paste whose end was lost", kitty: true, during: []string{"\x1b[200~rm"}, pause: pasteSafetyDelay, pauses: 2, after: []string{"\x1b[97;1u"}, want: "a"},
		{name: "a paste lost before the discard", before: []string{"\x1b[200~a"}, during: []string{"b"}, pause: pasteSafetyDelay, pauses: 2, after: []string{"ls"}, want: "\x1b[200~als"},
		{name: "a later paste", during: []string{"x"}, after: []string{"\x1b[200~a\x1b[201~"}, want: "\x1b[200~a\x1b[201~"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pump := newTerminalInputPump(nil)
				if tt.kitty {
					pump.keys.enable()
				}
				var got []byte
				read := func(chunks []string) {
					for _, chunk := range chunks {
						got = append(got, pump.keepTyped([]byte(chunk), pump.discardState())...)
					}
				}
				read(tt.before)
				if tt.stallBefore {
					<-time.After(pasteSafetyDelay)
				}
				pump.setDiscarding(true)
				read(tt.during)
				pump.setDiscarding(false)
				<-time.After(tt.pause)
				if tt.pauses == 2 {
					read([]string{"x"})
					<-time.After(tt.pause)
				}
				read(tt.after)
				require.Equal(t, tt.want, string(got))
			})
		})
	}
}

// TestPumpOlderReadKeepsDiscardOpen classifies a read taken just before a
// discard started: it must not end the dropping of a paste begun during it.
func TestPumpOlderReadKeepsDiscardOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pump := newTerminalInputPump(nil)
		older := pump.discardState()
		pump.setDiscarding(true)
		pump.keepTyped([]byte("x"), older)
		pump.keepTyped([]byte("\x1b[200~rm"), pump.discardState())
		pump.setDiscarding(false)
		require.Equal(t, "ls", string(pump.keepTyped([]byte("\r\x1b[201~ls"), pump.discardState())))
	})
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
