package kafka

import (
	"context"
	"errors"
	"hash/fnv"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
)

// One account's commands must arrive in the order they were produced, or a close
// can be answered after the next tick has already asked for it again. Hashing the
// key is what gives that, and the hash is the same shape trading's producer uses
// so both ends agree on where an account lives.
func TestPartitionerIsStablePerKey(t *testing.T) {
	accounts := []uuid.UUID{
		uuid.MustParse("019e0000-0000-7000-8000-000000000001"),
		uuid.MustParse("019e0000-0000-7000-8000-000000000002"),
		uuid.MustParse("019e0000-0000-7000-8000-00000000c0ff"),
	}
	p := keyHashPartitioner{}

	for _, id := range accounts {
		key := []byte(id.String())
		first := p.Partition(&kgo.Record{Key: key}, 6)
		require.GreaterOrEqual(t, first, 0)
		require.Less(t, first, 6)

		for i := 0; i < 20; i++ {
			require.Equal(t, first, p.Partition(&kgo.Record{Key: key}, 6),
				"the same account, the same partition, every time")
		}

		h := fnv.New32a()
		_, _ = h.Write(key)
		require.Equal(t, int(h.Sum32()%6), first, "the same rule trading routes by")

		require.Equal(t, 0, p.Partition(&kgo.Record{Key: key}, 1))
		require.Equal(t, 0, p.Partition(&kgo.Record{Key: key}, 0), "no partitions is not a crash")
	}

	require.True(t, p.RequiresConsistency(&kgo.Record{}),
		"an unkeyed record must not be spread at random across partitions")
	require.Equal(t, 0, p.Partition(&kgo.Record{}, 0))
	require.Less(t, p.Partition(&kgo.Record{}, 6), 6, "an unkeyed record still lands somewhere valid")
}

// The partitioner is asked per topic, and every topic gets the same rule: this
// service sends no topic whose ordering should differ from another's.
func TestPartitionerDoesNotCareAboutTheTopic(t *testing.T) {
	p := keyHashPartitioner{}
	key := []byte("019e0000-0000-7000-8000-000000000001")
	want := p.Partition(&kgo.Record{Key: key}, 6)

	for _, topic := range []string{"fx.orders", "fx.trades", "anything"} {
		require.Equal(t, want, p.ForTopic(topic).Partition(&kgo.Record{Key: key}, 6),
			"every topic the service publishes to is ordered the same way")
	}
}

// A fetched record becomes a broker.Message with the wire's own metadata intact:
// the key is what the event's account is taken from when the payload omits it, and
// the timestamp is what staleness is measured against.
func TestMessagesKeepsTheWireMetadata(t *testing.T) {
	at := time.Unix(1_700_000_000, 1_000)
	rec := &kgo.Record{
		Topic:     "fx.trades",
		Key:       []byte("019e0000-0000-7000-8000-000000000001"),
		Value:     []byte(`{"command_id":"x"}`),
		Headers:   []kgo.RecordHeader{{Key: "source", Value: []byte("RISK_ENGINE")}},
		Timestamp: at,
		Offset:    42,
		Partition: 3,
	}

	msgs := messages([]*kgo.Record{rec})
	require.Len(t, msgs, 1)
	require.Equal(t, "fx.trades", msgs[0].Topic)
	require.Equal(t, "019e0000-0000-7000-8000-000000000001", msgs[0].Key)
	require.Equal(t, `{"command_id":"x"}`, string(msgs[0].Value))
	require.Equal(t, map[string]string{"source": "RISK_ENGINE"}, msgs[0].Headers)
	require.Equal(t, at, msgs[0].PublishTime)

	got, ok := msgs[0].ID.(*kgo.Record)
	require.True(t, ok, "the ID is the transport's handle, which the service never inspects")
	require.Equal(t, int64(42), got.Offset)
	require.Equal(t, int32(3), got.Partition)
}

// A record with no headers yields a nil map rather than an empty one, and reading
// from a nil map is fine in Go: nothing here has to guard every header lookup.
func TestHeadersAreNilWhenThereAreNone(t *testing.T) {
	require.Nil(t, headers(&kgo.Record{}))

	msgs := messages([]*kgo.Record{{Topic: "fx.orders"}})
	require.Equal(t, "", msgs[0].Headers["source"],
		"an absent header reads as not-our-source rather than panicking")
}

// Startup refuses to run rather than run without a broker, so the failure has to
// name the addresses someone has to fix.
func TestGateNamesTheBrokerItCouldNotReach(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := probe.Addr().String()
	require.NoError(t, probe.Close())

	_, err = Gate(context.Background(), []string{addr}, []string{"fx.quotes"})
	require.Error(t, err)
	require.Contains(t, err.Error(), addr, "the message has to say which address failed")
	require.Contains(t, err.Error(), "broker unreachable")
}

// A producer only publishes to what the gate verified. A broker configured to
// create topics on demand must not be able to answer the service's first send by
// making a topic nobody created, so the refusal happens here rather than on the
// wire — and a test with no broker to lie to proves it.
func TestProducerRefusesATopicItDidNotVerify(t *testing.T) {
	p, err := NewProducer([]string{"127.0.0.1:9092"}, broker.NewTopics("fx.orders"))
	require.NoError(t, err)
	defer func() { require.NoError(t, p.Close()) }()

	err = p.Produce(context.Background(), []broker.Message{
		{Topic: "fx.orders", Key: "a", Value: []byte("close")},
		{Topic: "fx.quotes", Key: "b", Value: []byte("close")},
	})
	require.ErrorIs(t, err, broker.ErrTopicNotVerified,
		"the whole burst is refused, so a stopped-out account's closes are not half-sent")
	require.ErrorContains(t, err, "fx.quotes")
}

// Building a producer without the gate's set is a wiring mistake, and it is
// reported at construction rather than as a producer that refuses everything it
// is later asked to send.
func TestProducerNeedsTheVerifiedTopics(t *testing.T) {
	_, err := NewProducer([]string{"127.0.0.1:9092"}, nil)
	require.ErrorContains(t, err, "needs the topics Gate verified")
}

// Subscribing a group to a name nobody created is the other way a topic gets
// made, and a broker with auto-creation on answers it by creating one.
func TestConsumerRefusesATopicItDidNotVerify(t *testing.T) {
	_, err := NewConsumer(ConsumerOptions{
		Brokers:  []string{"127.0.0.1:9092"},
		Group:    "fxts-common-test-group",
		Topics:   []string{"fx.trades"},
		Verified: broker.NewTopics("fx.orders"),
	})
	require.ErrorIs(t, err, broker.ErrTopicNotVerified)
	require.ErrorContains(t, err, "fx.trades")
}

// A Job's Commit is the service's decision, so the seam must hand the handler a
// Job whose Commit exists — an adapter that left it nil would commit nothing and
// the service would silently never advance.
func TestConsumerLagStartsEmpty(t *testing.T) {
	c, err := NewConsumer(ConsumerOptions{
		Brokers:  []string{"127.0.0.1:9092"},
		Group:    "fxts-common-test-group",
		Topics:   []string{"fx.trades"},
		Verified: broker.NewTopics("fx.trades"),
	})
	require.NoError(t, err)
	require.NoError(t, c.Close())

	require.Empty(t, c.Lag(), "nothing has been polled, so there is nothing to report")
}

// --- one partition's worker: who stops it, and what happens to its queue ------

func newTestConsumer(queue int) *Consumer {
	return &Consumer{
		opts:    ConsumerOptions{QueueSize: queue, FromEarliest: true},
		workers: make(map[tpKey]*partitionWorker),
		lag:     make(map[tpKey]int64),
	}
}

var traded = tpKey{topic: "fx.trades", partition: 3}

// Feed the worker directly in tests of its delivery and commit lifecycle.
func (w *partitionWorker) submit(job broker.Job, ctx context.Context) bool {
	select {
	case <-w.ctx.Done():
		return false
	default:
	}
	select {
	case w.jobs <- job:
		return true
	case <-w.ctx.Done():
		return false
	case <-ctx.Done():
		return false
	}
}

// Trading may enqueue work and call Commit after its handler returns. Kafka
// commits offset + 1 for the entire partition, including every earlier record.
func TestDelayedJobCannotBeSkippedByALaterCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestConsumer(4)
		defer c.stopAll()
		ctx := context.Background()
		var deferred func() error
		var commits []int
		handler := func(_ context.Context, j broker.Job) error {
			if j.Msgs[0].Key == "delayed" {
				deferred = j.Commit
				return nil
			}
			return j.Commit()
		}
		job := func(id int, key string) broker.Job {
			return broker.Job{Msgs: []broker.Message{{Key: key}}, Commit: func() error {
				commits = append(commits, id)
				return nil
			}}
		}
		w := c.worker(traded, ctx, handler)
		w.submit(job(20, "delayed"), ctx)
		w.submit(job(21, "immediate"), ctx)
		synctest.Wait()
		require.Empty(t, commits, "offset 21 would also acknowledge unresolved offset 20")
		other := c.worker(tpKey{"fx.trades", 4}, ctx, handler)
		other.submit(job(90, "independent"), ctx)
		synctest.Wait()
		require.Equal(t, []int{90}, commits)
		require.NoError(t, deferred())
		synctest.Wait()
		require.Equal(t, []int{90, 20, 21}, commits)
	})
}

func TestFailedJobIsRedeliveredBeforeNextOffset(t *testing.T) {
	for _, failCommit := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			c := newTestConsumer(4)
			defer c.stopAll()
			ctx := context.Background()
			var deliveries []string
			w := c.worker(traded, ctx, func(_ context.Context, j broker.Job) error {
				deliveries = append(deliveries, j.Msgs[0].Key)
				if len(deliveries) == 1 && !failCommit {
					return errors.New("handler failed")
				}
				_ = j.Commit() // even a handler that only logs a commit failure
				return nil
			})
			w.submit(broker.Job{Msgs: []broker.Message{{Key: "A"}}, Commit: func() error {
				if len(deliveries) == 1 {
					return errors.New("commit failed")
				}
				return nil
			}}, ctx)
			w.submit(broker.Job{Msgs: []broker.Message{{Key: "B"}}, Commit: func() error { return nil }}, ctx)
			time.Sleep(time.Minute) // fake clock; advance through transport redelivery
			synctest.Wait()
			require.Equal(t, []string{"A", "A", "B"}, deliveries)
		})
	}
}

func TestRevocationInvalidatesDeferredCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestConsumer(2)
		ctx := context.Background()
		var deferred func() error
		var commits int
		w := c.worker(traded, ctx, func(_ context.Context, job broker.Job) error {
			deferred = job.Commit
			return nil
		})
		w.submit(broker.Job{Commit: func() error { commits++; return nil }}, ctx)
		synctest.Wait()
		c.revoke(ctx, nil, map[string][]int32{traded.topic: {traded.partition}})
		require.Error(t, deferred(), "an old callback must not commit for the new owner")
		require.Zero(t, commits)
	})
}

// A revocation and a shutdown can both stop the same partition, on different
// goroutines, in either order, and franz-go can hand the same revoked partition
// more than once. A worker whose queue is closed to stop it makes that a panic —
// close of closed channel, or send on closed channel from the poller — which is why
// stopping is a quit signal guarded by a sync.Once rather than a close of the queue.
func TestStoppingTheSamePartitionTwiceIsNotAPanic(t *testing.T) {
	c := newTestConsumer(4)
	handler := func(context.Context, broker.Job) error { return nil }

	w := c.worker(traded, context.Background(), handler)
	require.Equal(t, w, c.worker(traded, context.Background(), handler), "one partition, one worker")

	revoked := map[string][]int32{"fx.trades": {traded.partition}}
	ctx := context.Background()
	c.revoke(ctx, nil, revoked)
	c.revoke(ctx, nil, revoked)
	c.stopAll()
	c.stopAll()

	require.False(t, w.submit(broker.Job{Topic: traded.topic, Partition: traded.partition}, ctx),
		"submitting to a stopped worker must report it rather than send into a dead queue. Its "+
			"queue has room here on purpose: a ready send and a ready quit are a coin flip unless "+
			"submit checks stopping first")

	// A partition that comes back gets a worker of its own: the stopped one is gone
	// from the map, and reusing it would mean a queue nobody reads.
	reborn := c.worker(traded, ctx, handler)
	require.NotEqual(t, w, reborn)
	require.True(t, reborn.submit(broker.Job{Topic: traded.topic, Partition: traded.partition}, ctx))
	c.stopAll()
}

// Work that was queued but never started is dropped when the partition is revoked.
// Its offsets were never committed, so the partition's next owner reads it again, and
// running it here as well would publish the same decision twice. The job already
// being handled still finishes — a half-applied batch is the state a wrong
// FORCE_CLOSE is decided from.
func TestRevocationFinishesTheJobInFlightAndDropsTheQueuedOne(t *testing.T) {
	c := newTestConsumer(4)

	var mu sync.Mutex
	var handled []int32
	inFlight := make(chan struct{})
	release := make(chan struct{})

	handler := func(_ context.Context, job broker.Job) error {
		mu.Lock()
		handled = append(handled, job.Partition)
		first := len(handled) == 1
		mu.Unlock()
		if first {
			close(inFlight)
			<-release
		}
		return nil
	}

	ctx := context.Background()
	w := c.worker(traded, ctx, handler)
	require.True(t, w.submit(broker.Job{Partition: 1}, ctx))
	<-inFlight
	require.True(t, w.submit(broker.Job{Partition: 2}, ctx), "queued behind the job in flight")

	done := make(chan struct{})
	go func() { c.revoke(ctx, nil, map[string][]int32{"fx.trades": {traded.partition}}); close(done) }()

	require.Eventually(t, func() bool {
		c.workersMu.Lock()
		defer c.workersMu.Unlock()
		return len(c.workers) == 0
	}, time.Second, 5*time.Millisecond, "the revoked partition should leave the map before its worker is waited on")

	close(release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("revoke did not return: the job in flight never finished")
	}

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []int32{1}, handled, "the queued job must not run after a revocation")
}

// The engine reconciles against Postgres when it loses partitions, because its state
// comes from the snapshot plus events rather than from partition ownership: losing a
// partition must not lose the accounts that arrived through it. That has to happen
// even when no records had been fetched on that partition, so it is reported from the
// revocation itself and not from the workers dropped.
func TestRevocationReportsLostTopicsEvenWithNoWorker(t *testing.T) {
	c := newTestConsumer(4)
	var lost []string
	c.opts.OnRevoked = func(topics []string) { lost = topics }

	c.revoke(context.Background(), nil, map[string][]int32{"fx.trades": {7}})
	require.Equal(t, []string{"fx.trades"}, lost)

	lost = nil
	c.revoke(context.Background(), nil, map[string][]int32{})
	require.Nil(t, lost, "an empty revocation is not a lost partition")
}

// The workers map is written by the poller and by franz-go's rebalance goroutine, and
// read by stopAll on the way out. Under -race this is the test that says so: a plain
// map would report a concurrent read and write here, and the production failure is a
// partition whose worker is recreated after it was stopped.
func TestWorkersRebalanceAndShutdownFromSeveralGoroutines(t *testing.T) {
	c := newTestConsumer(8)
	handler := func(_ context.Context, job broker.Job) error { return job.Commit() }
	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				key := tpKey{topic: "fx.trades", partition: int32(j % 4)}
				w := c.worker(key, ctx, handler)
				if !w.submit(broker.Job{Topic: key.topic, Partition: key.partition, Commit: func() error { return nil }}, ctx) {
					return // stopped by a concurrent revoke, which is the point
				}
			}
		}()
	}
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				c.revoke(ctx, nil, map[string][]int32{"fx.trades": {int32(j % 4)}})
			}
		}()
	}
	wg.Wait()

	c.stopAll()
	c.workersMu.Lock()
	defer c.workersMu.Unlock()
	require.Empty(t, c.workers, "shutdown leaves no worker behind")
	require.Empty(t, c.Lag(), "a stopped consumer reports no lag, not a stale one")
}

var _ broker.Handler = func(context.Context, broker.Job) error { return nil }

func TestStartOffsetResponseWithTopicIDInsteadOfName(t *testing.T) {
	// OffsetCommit v10+ replaces the topic name with its ID.
	resp := &kmsg.OffsetCommitResponse{Version: 10, Topics: []kmsg.OffsetCommitResponseTopic{{
		TopicID: [16]byte{1}, Partitions: []kmsg.OffsetCommitResponseTopicPartition{{Partition: 3}},
	}}}
	require.NoError(t, anchorResult(traded, resp, nil))
	resp.Topics[0].Partitions[0].ErrorCode = 25 // UNKNOWN_MEMBER_ID
	require.Error(t, anchorResult(traded, resp, nil), "no dispatch if the coordinator rejects the anchor")
	resp.Topics[0].Partitions = nil
	require.Error(t, anchorResult(traded, resp, nil), "a missing partition is not a receipt")
}
