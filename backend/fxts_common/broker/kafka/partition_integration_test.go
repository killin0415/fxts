//go:build integration

package kafka

import (
	"context"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Never send test payloads to real command topics. These integration fixtures
// require permission to create and delete a private two-partition topic, or
// TEST_KAFKA_ACK_TOPIC naming an existing dedicated topic (at least two
// partitions, no concurrent producers).
type partitionFixture struct {
	t        *testing.T
	ctx      context.Context
	producer *kgo.Client
	opts     ConsumerOptions
}

func newPartitionFixture(t *testing.T) partitionFixture {
	t.Helper()
	brokers := integrationBrokers(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)
	topic := "fxts-ack-test-" + uuid.NewV7().String()
	p, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	t.Cleanup(p.Close)
	group := topic
	if provided := os.Getenv("TEST_KAFKA_ACK_TOPIC"); provided != "" {
		topic = provided
	} else {
		create := kmsg.NewPtrCreateTopicsRequest()
		entry := kmsg.NewCreateTopicsRequestTopic()
		entry.Topic = topic
		entry.NumPartitions = 2
		entry.ReplicationFactor = 1
		create.Topics = []kmsg.CreateTopicsRequestTopic{entry}
		resp, err := create.RequestWith(ctx, p)
		require.NoError(t, err)
		require.Len(t, resp.Topics, 1)
		require.Zero(t, resp.Topics[0].ErrorCode)
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 8*time.Second)
			defer stop()
			req := kmsg.NewPtrDeleteTopicsRequest()
			req.TopicNames = []string{topic}
			row := kmsg.NewDeleteTopicsRequestTopic()
			row.Topic = &topic
			req.Topics = []kmsg.DeleteTopicsRequestTopic{row}
			r, err := req.RequestWith(cleanup, p)
			require.NoError(t, err)
			require.Len(t, r.Topics, 1)
			require.Zero(t, r.Topics[0].ErrorCode)
		})
	}
	verified, err := Gate(ctx, brokers, []string{topic})
	require.NoError(t, err)
	return partitionFixture{t, ctx, p, ConsumerOptions{Brokers: brokers, Topics: []string{topic}, Group: group, Verified: verified, QueueSize: 1, MaxPoll: 1}}
}
func (f partitionFixture) send(partition int32, val string) int64 {
	f.t.Helper()
	rec := &kgo.Record{Topic: f.opts.Topics[0], Partition: partition, Value: []byte(val)}
	require.NoError(f.t, f.producer.ProduceSync(f.ctx, rec).FirstErr())
	return rec.Offset
}
func (f partitionFixture) start(handler broker.Handler) (*Consumer, func()) {
	f.t.Helper()
	c, err := NewConsumer(f.opts)
	require.NoError(f.t, err)
	ctx, cancel := context.WithCancel(f.ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = c.Start(ctx, handler) }()
	stop := sync.OnceFunc(func() { cancel(); <-done; _ = c.Close() })
	f.t.Cleanup(stop)
	return c, stop
}

// A probe observed on partition 1 establishes that this group has joined at the
// tail, without racing the assignment with a fixed sleep.
func (f partitionFixture) joined(seen <-chan struct{}) {
	f.t.Helper()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-seen:
			return
		case <-f.ctx.Done():
			f.t.Fatal("group never joined")
		case <-tick.C:
			f.send(1, "probe")
		}
	}
}
func probe(j broker.Job, joined chan struct{}) bool {
	if j.Partition != 1 || string(j.Msgs[0].Value) != "probe" {
		return false
	}
	select {
	case joined <- struct{}{}:
	default:
	}
	return true
}

func TestUncommittedFirstTailRecordSurvivesRejoin(t *testing.T) {
	f := newPartitionFixture(t)
	f.send(0, "historical")
	first := make(chan string, 4)
	joined := make(chan struct{}, 1)
	_, stop := f.start(func(_ context.Context, j broker.Job) error {
		if probe(j, joined) {
			return j.Commit()
		}
		first <- string(j.Msgs[0].Value)
		return nil // durable work never completed
	})
	f.joined(joined)
	f.send(0, "unresolved")
	select {
	case v := <-first:
		require.Equal(t, "unresolved", v, "do not consume pre-join financial records")
	case <-f.ctx.Done():
		t.Fatal("first delivery missing")
	}
	stop()
	next := make(chan string, 4)
	rejoined := make(chan struct{}, 1)
	f.start(func(_ context.Context, j broker.Job) error {
		if probe(j, rejoined) {
			return j.Commit()
		}
		next <- string(j.Msgs[0].Value)
		return j.Commit()
	})
	f.joined(rejoined)
	f.send(0, "later")
	select {
	case v := <-next:
		require.Equal(t, "unresolved", v, "tail reset bypassed the first uncommitted job")
	case <-f.ctx.Done():
		t.Fatal("no post-rejoin delivery")
	}
}

func TestSaturatedPartitionDoesNotBlockAnotherPoll(t *testing.T) {
	f := newPartitionFixture(t)
	joined := make(chan struct{}, 1)
	blocked := make(chan struct{}, 1)
	progressed := make(chan struct{}, 1)
	release := make(chan struct{})
	caughtUp := make(chan string, 16)
	defer close(release)
	c, _ := f.start(func(ctx context.Context, j broker.Job) error {
		if probe(j, joined) {
			return j.Commit()
		}
		val := string(j.Msgs[0].Value)
		if j.Partition == 1 {
			progressed <- struct{}{}
			return j.Commit()
		}
		if val == "blocked" {
			blocked <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		caughtUp <- val
		return j.Commit()
	})
	f.joined(joined)
	first := f.send(0, "blocked")
	select {
	case <-blocked:
	case <-f.ctx.Done():
		t.Fatal("worker never blocked")
	}
	for i := 0; i < 10; i++ {
		f.send(0, strconv.Itoa(i))
	}
	require.Eventually(t, func() bool {
		off := c.client.UncommittedOffsets()[f.opts.Topics[0]][0]
		paused := c.client.PauseFetchPartitions(nil)
		return off.Offset >= first+3 || len(paused[f.opts.Topics[0]]) != 0
	}, 8*time.Second, 20*time.Millisecond, "partition never reached its bounded capacity")
	f.send(1, "independent")
	select {
	case <-progressed:
	case <-time.After(8 * time.Second):
		t.Fatal("full partition A stopped new polls for B")
	}
	// Release the worker and verify no overflow record was discarded or overtook another.
	release <- struct{}{}
	for i := -1; i < 10; i++ {
		want := "blocked"
		if i >= 0 {
			want = strconv.Itoa(i)
		}
		select {
		case got := <-caughtUp:
			require.Equal(t, want, got)
		case <-f.ctx.Done():
			t.Fatal("backlogged partition did not drain")
		}
	}
}
