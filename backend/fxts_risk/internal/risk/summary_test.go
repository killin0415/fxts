package risk

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/logger"

	"github.com/stretchr/testify/require"
)

// These tests are about how often the engine speaks. The pass summary is one INFO
// line, and the whole reason it is conditional is that a price feed delivers a batch
// per tick: a trigger of "this pass applied a quote" makes the log's rate the
// market's rate, and the line every tick says is that nothing was decided.
//
// What remains is a line for a decision, for a change in which accounts this process
// can decide at all, and for the heartbeat that proves silence is calm rather than a
// stalled loop.

// captureLogs points the process-wide logger at a buffer for the duration of a test.
// logger.L is a variable precisely so a test can do this; the real handler is silent
// under `go test`, which would otherwise make these assertions impossible.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	original := logger.L
	buf := &bytes.Buffer{}
	logger.L = slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	t.Cleanup(func() { logger.L = original })
	return buf
}

// summaries are the pass lines written so far, one entry per line.
func summaries(buf *bytes.Buffer) []string {
	var out []string
	for _, line := range strings.Split(strings.TrimRight(buf.String(), "\n"), "\n") {
		if strings.Contains(line, "risk.evaluate") {
			out = append(out, line)
		}
	}
	return out
}

// The same book as the breach tests — balance 1000, one BUY of 10000 at 1.1 with
// margin 1100 — priced at an ask that keeps Equity well above the level: nothing is
// decided to be closed on any tick.
const healthyAsk = "1.2000000000"
const healthyBid = "1.1900000000"

func TestQuoteTicksAloneWriteNothing(t *testing.T) {
	buf := captureLogs(t)
	h := newHarness(t, breachedSnapshot(acctA, order1))
	require.Len(t, h.view.Replace(h.db.snap), 0)

	// The first pass always writes one, and it is the line that says this process
	// can decide accounts at all — the difference between a feed that arrived and
	// one that did not.
	committed, err := h.quotePass(h.quote("EURUSD", healthyAsk, healthyBid))
	require.NoError(t, err)
	require.True(t, committed, "the pass still commits what it applied")
	lines := summaries(buf)
	require.Len(t, lines, 1)
	require.Contains(t, lines[0], "evaluated=1")
	require.Contains(t, lines[0], "quotes_held=1")

	// Every tick after that applies a price and reaches the same answer. Twenty of
	// them write nothing, however fast they arrive.
	for i := 0; i < 20; i++ {
		h.clock.advance(200 * time.Millisecond)
		_, err := h.quotePass(h.quote("EURUSD", healthyAsk, healthyBid))
		require.NoError(t, err)
	}
	require.Len(t, summaries(buf), 1, "twenty-one quote ticks added no lines")
	require.Equal(t, 1, h.engine.Stats().QuoteApplied,
		"the last pass applied a quote anyway — the work happened, it is just not a line")

	// The heartbeat is what distinguishes "nothing to say" from "stopped working".
	h.clock.advance(60 * time.Second)
	_, err = h.quotePass(h.quote("EURUSD", healthyAsk, healthyBid))
	require.NoError(t, err)
	lines = summaries(buf)
	require.Len(t, lines, 2, "a summary is due after SyncInterval")
	require.Contains(t, lines[1], "evaluated=1")

	// A pass that received nothing at all says so by name rather than by silence.
	h.clock.advance(60 * time.Second)
	h.engine.quotePass(t.Context(), nil)
	lines = summaries(buf)
	require.Len(t, lines, 3)
	require.Contains(t, lines[2], `reason="nothing moved"`)
}

// A breach is written once: the WARN with the numbers, and one summary naming the
// burst. Staying under the level is a state, so the following ticks have nothing
// new to say even though they keep counting the same breach.
func TestABreachIsWrittenOnceThenGoesQuiet(t *testing.T) {
	buf := captureLogs(t)
	h := newHarness(t, breachedSnapshot(acctA, order1))
	require.Len(t, h.view.Replace(h.db.snap), 0)

	// An ask of 1.055 puts Equity at 550 over Used Margin 1100: exactly 0.5.
	_, err := h.quotePass(h.quote("EURUSD", "1.0550000000", "1.0549000000"))
	require.NoError(t, err)

	require.Contains(t, buf.String(), "account below stop-out level")
	require.Contains(t, buf.String(), "close burst published")

	lines := summaries(buf)
	require.Len(t, lines, 1, "the breach and the burst are one summary, not two")
	require.Contains(t, lines[0], "breaches=1")
	require.Contains(t, lines[0], "closes_published=1")

	// The close is pending, so the next ticks plan nothing, and the account is still
	// below the level — a count that has not moved is not news. The gauge carries it.
	for i := 0; i < 5; i++ {
		h.clock.advance(200 * time.Millisecond)
		_, err := h.quotePass(h.quote("EURUSD", "1.0550000000", "1.0549000000"))
		require.NoError(t, err)
	}
	require.Len(t, summaries(buf), 1, "a breach that persists is not re-reported every tick")
	require.Equal(t, 1, h.engine.Stats().Below, "and it is still being counted")
}

// Losing the ability to decide is as important as gaining it: a price feed that
// stops must not look like a market that is calm.
func TestGoingUnpricedWritesALine(t *testing.T) {
	buf := captureLogs(t)
	h := newHarness(t, breachedSnapshot(acctA, order1))
	require.Len(t, h.view.Replace(h.db.snap), 0)

	_, err := h.quotePass(h.quote("EURUSD", healthyAsk, healthyBid))
	require.NoError(t, err)
	require.Len(t, summaries(buf), 1, "the first pass says what this process can decide")

	// A batch stamped 1.5s ago is newer than the price this process holds, so it is
	// applied — and then judged stale, because QuoteMaxAge is 1s. That is the
	// delayed-feed case. A feed that stops entirely is found at the next reconcile,
	// which evaluates every account rather than only the ones a batch named.
	h.clock.advance(2 * time.Second)
	_, err = h.quotePass(h.quoteAt("EURUSD", healthyAsk, healthyBid,
		h.clock.now().Add(-1500*time.Millisecond)))
	require.NoError(t, err)

	lines := summaries(buf)
	require.Len(t, lines, 2, "an account becoming Undecidable is worth a line")
	require.Contains(t, lines[1], "evaluated=0")
	require.Contains(t, lines[1], "unpriced=1")

	// It stays Unpriced, which is not news again: the count has not moved.
	for i := 0; i < 3; i++ {
		h.clock.advance(200 * time.Millisecond)
		_, err := h.quotePass(h.quoteAt("EURUSD", healthyAsk, healthyBid,
			h.clock.now().Add(-1500*time.Millisecond)))
		require.NoError(t, err)
	}
	require.Len(t, summaries(buf), 2, "and staying there is not news again")
	require.Equal(t, 1, h.engine.Stats().Unpriced, "and it is still being counted")
}

// A close that could not be sent is the one failure a summary must carry: the
// offsets stayed where they were, and that is only visible in the log.
func TestAFailedPublishAlwaysWritesALine(t *testing.T) {
	buf := captureLogs(t)
	h := newHarness(t, breachedSnapshot(acctA, order1))
	require.Len(t, h.view.Replace(h.db.snap), 0)
	h.prod.err = errors.New("broker said no")

	_, err := h.quotePass(h.quote("EURUSD", "1.0550000000", "1.0549000000"))
	require.Error(t, err)
	require.Contains(t, buf.String(), "close burst not published")

	lines := summaries(buf)
	require.Len(t, lines, 1)
	require.Contains(t, lines[0], "closes_published=0")
	require.Contains(t, lines[0], `reason="broker said no"`)

	// It keeps failing: the retry is loud every time, because a risk engine that
	// cannot ask for a close is not protecting anything.
	for i := 0; i < 3; i++ {
		h.clock.advance(200 * time.Millisecond)
		_, err := h.quotePass(h.quote("EURUSD", "1.0550000000", "1.0549000000"))
		require.Error(t, err)
	}
	require.Len(t, summaries(buf), 4, "a publish failure is not silenced by repetition")
}
