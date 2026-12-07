package exec

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/stretchr/testify/require"
)

func TestLiveFlushTimeoutStopsIntakeForRedelivery(t *testing.T) {
	h := newHarness(t, func(e *Engine) {
		e.MaxMsgs = 1
		e.ShutdownBudget = 20 * time.Millisecond
	})
	h.applier.delay = time.Hour
	var acked acks
	err := h.engine.Handle(context.Background(), broker.Job{
		Msgs: []broker.Message{createMsg(uuid.NewV7(), uuid.NewV7(), "100")}, Commit: acked.fn,
	})
	require.NoError(t, err)
	select {
	case <-h.stopped:
		require.ErrorIs(t, h.runErr, context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("no callback can resolve this poll: the engine must stop so the broker can redeliver")
	}
	require.Zero(t, acked.got())
}
