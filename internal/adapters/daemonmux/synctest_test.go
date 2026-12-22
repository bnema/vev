package daemonmux

import (
	"bytes"
	"regexp"
	"runtime"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

var bubbleHeader = regexp.MustCompile(`(?m)^goroutine \d+ .*(synctest bubble \d+)\]:$`)

// bubbleGoroutines counts the live goroutines of the calling test's synctest
// bubble once the others are blocked. runtime.NumGoroutine cannot pin a leak
// here: it covers the whole process and still counts goroutines that already
// left the bubble but are not recycled yet.
func bubbleGoroutines(t *testing.T) int {
	t.Helper()
	synctest.Wait()
	stacks := make([]byte, 1<<20)
	for {
		n := runtime.Stack(stacks, true)
		if n < len(stacks) {
			stacks = stacks[:n]
			break
		}
		stacks = make([]byte, 2*len(stacks))
	}
	// The calling goroutine is always listed first.
	headers := bubbleHeader.FindAllSubmatch(stacks, -1)
	require.NotEmpty(t, headers, "bubbleGoroutines must run inside a synctest bubble")
	count := 0
	for _, header := range headers {
		if bytes.Equal(header[1], headers[0][1]) {
			count++
		}
	}
	return count
}

// requireNoBubbleLeak checks the bubble is back to its earlier goroutine count.
func requireNoBubbleLeak(t *testing.T, before int, msg string) {
	t.Helper()
	require.LessOrEqual(t, bubbleGoroutines(t), before, msg)
}

// inBubble adapts body to a subtest running in its own synctest bubble.
func inBubble(body func(*testing.T)) func(*testing.T) {
	return func(t *testing.T) { synctest.Test(t, body) }
}

// requireSettled checks a stable condition after all bubble workers block.
func requireSettled(t *testing.T, condition func() bool, msgAndArgs ...any) {
	t.Helper()
	synctest.Wait()
	require.True(t, condition(), msgAndArgs...)
}
