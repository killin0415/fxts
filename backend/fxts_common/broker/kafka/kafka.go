// Package kafka implements broker.Consumer and broker.Producer on Kafka,
// Redpanda or any Kafka-compatible broker.
//
// Two consumer shapes matter here, and they are opposite on purpose:
//
//   - fx.trades joins one shared group, so each partition has exactly one
//     consumer and one account's events stay in order;
//   - fx.quotes joins a group named after the instance, so the instance is its
//     own group and receives every quote batch. A shared group would hand this
//     process a sixth of the prices, and every account in a partition that saw
//     no quotes would be Unpriced forever.
//
// Offsets are committed manually, by the handler, and only after the handler has
// finished. Auto-commit would advance offsets the moment records are fetched,
// which is before any decision has been published: that turns a crash into
// accounts nobody is watching.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

// ConsumerOptions configures one Kafka consumer group.
type ConsumerOptions struct {
	Brokers []string
	Group   string
	Topics  []string
	// Verified is the set of topics Gate confirmed exist. Subscribing to a name
	// outside it is refused here: a broker configured to create topics on demand
	// would answer a group that subscribes an unknown name by creating it, and
	// the service is not the one that creates topics (broker.Topics).
	Verified *broker.Topics
	// FromEarliest replays the topic on first join, when the group has no
	// committed offsets. Quotes want that: prices are absolute and last-wins
	// makes a replay harmless. Events do not — a replay of close deltas would
	// credit the same balance twice against a snapshot that already contains
	// them.
	FromEarliest bool
	// MaxPoll caps records per poll, which bounds how much work one Job carries.
	MaxPoll int
	// QueueSize bounds this partition's queue. A full queue pauses fetching
	// that partition, not polling the rest of the group.
	QueueSize int
	// OnRevoked runs after the workers for the lost partitions have stopped.
	// This service uses it to reconcile immediately: its state comes from the
	// snapshot plus events, not from partition ownership, so losing a partition
	// must not lose the accounts that came from it.
	OnRevoked func(topics []string)
}

// Consumer polls assigned partitions and delivers one Job per partition poll.
//
// Each partition gets its own worker goroutine: a worker that blocks stops its
// own partition's delivery and leaves the others alone.
type Consumer struct {
	client *kgo.Client
	opts   ConsumerOptions

	// per partition: a queue of jobs plus the quit signal that stops its worker.
	// revoke runs on franz-go's rebalance goroutine while Start and stopAll run on
	// the poller's, so the map needs the lock.
	workers   map[tpKey]*partitionWorker
	workersMu sync.Mutex

	// lag is records behind the high watermark per partition, as last polled.
	lag   map[tpKey]int64
	lagMu sync.Mutex
}

// commitTimeout bounds a broker offset commit within its assignment lifetime.
const commitTimeout = 5 * time.Second

// tpKey identifies one partition of one topic.
type tpKey struct {
	topic     string
	partition int32
}

// partitionWorker is one partition's queue and the goroutine that works it.
//
// Shutdown cancels the assignment rather than closing jobs, for two reasons. Closing a
// channel someone may still be sending to panics, and a rebalance can revoke a
// partition while the poller is mid-send. And closing `jobs` lets the worker drain
// everything it has buffered, which is exactly the duplicate work a revocation exists
// to avoid: those offsets were never committed, and the partition's next owner reads
// them. A quit signal finishes the job in flight and drops the rest.
type partitionWorker struct {
	jobs   chan broker.Job
	ctx    context.Context
	stop   context.CancelFunc
	done   chan struct{}
	paused bool // guarded by Consumer.workersMu
}

func (w *partitionWorker) run(handler broker.Handler) {
	defer close(w.done)
	for w.ctx.Err() == nil {
		select {
		case job := <-w.jobs:
			for w.ctx.Err() == nil {
				err := w.deliver(handler, job)
				if err == nil || w.ctx.Err() != nil {
					break
				}
				// A Kafka poll position has already advanced, unlike a Pulsar nack.
				// Redeliver this poll, not the next one: committing the latter
				// would also acknowledge the failure. Other partitions keep going.
				logger.L.Warn("redelivering uncommitted partition job",
					"topic", job.Topic, "partition", job.Partition, "err", err)
				select {
				case <-time.After(250 * time.Millisecond):
				case <-w.ctx.Done():
				}
			}
		case <-w.ctx.Done():
			return
		}
	}
}

// A handler may hand Commit to a batcher and return before the database commits.
// Let it call the real synchronous commit, but do not release this partition for
// its next poll until the callback actually finishes. Retire a late callback on
// failure or revocation, including waiting for a commit that already started.
func (w *partitionWorker) deliver(handler broker.Handler, job broker.Job) error {
	commit := job.Commit
	done := make(chan struct{})
	var once sync.Once
	var result error
	job.Commit = func() error {
		once.Do(func() {
			result = w.ctx.Err()
			if result == nil {
				result = commit()
			}
			close(done)
		})
		return result
	}
	defer once.Do(func() { result = context.Canceled })
	if err := handler(w.ctx, job); err != nil {
		return err
	}
	select {
	case <-done:
		return result
	case <-w.ctx.Done():
		return w.ctx.Err()
	}
}

func NewConsumer(o ConsumerOptions) (*Consumer, error) {
	for _, t := range o.Topics {
		if !o.Verified.Has(t) {
			return nil, fmt.Errorf("kafka: subscribe %s as group %s: %w", t, o.Group, broker.ErrTopicNotVerified)
		}
	}
	if o.MaxPoll <= 0 {
		o.MaxPoll = 200
	}
	if o.QueueSize <= 0 {
		o.QueueSize = 1000
	}

	offset := kgo.NewOffset().AtEnd()
	if o.FromEarliest {
		offset = kgo.NewOffset().AtStart()
	}

	c := &Consumer{
		opts:    o,
		workers: make(map[tpKey]*partitionWorker),
		lag:     make(map[tpKey]int64),
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(o.Brokers...),
		kgo.ConsumerGroup(o.Group),
		kgo.ConsumeTopics(o.Topics...),
		kgo.ConsumeStartOffset(offset),
		// Committing is always the handler's decision, for the reason in the
		// package comment.
		kgo.DisableAutoCommit(),
		// Resuming a partition does not interrupt a broker fetch already
		// waiting on quiet peers. Bound the refill latency after backpressure.
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.BlockRebalanceOnPoll(),
		kgo.RequestTimeoutOverhead(10*time.Second),
		kgo.RetryBackoffFn(func(attempt int) time.Duration {
			d := time.Duration(1<<uint(attempt)) * 50 * time.Millisecond
			if d > 2*time.Second {
				d = 2 * time.Second
			}
			return d
		}),
		kgo.OnPartitionsRevoked(c.revoke),
		kgo.OnPartitionsLost(c.revoke),
	)
	if err != nil {
		return nil, err
	}
	c.client = client
	return c, nil
}

// Start polls until ctx is cancelled. It returns when every partition worker has
// finished its in-flight job.
func (c *Consumer) Start(ctx context.Context, handler broker.Handler) error {
	for {
		fetches := c.client.PollRecords(ctx, c.opts.MaxPoll)
		if ctx.Err() != nil {
			c.client.AllowRebalance()
			c.stopAll()
			return ctx.Err()
		}
		if fetches.IsClientClosed() {
			c.client.AllowRebalance()
			c.stopAll()
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			logger.L.Warn("fetch error", "topic", topic, "partition", partition, "err", err)
		})

		// Submit at most once per partition before releasing the rebalance gate.
		// The previous poll paused every full queue, so each returned partition
		// has room. Workers can only increase that room while we're dispatching.
		perPartition := make(map[tpKey][]*kgo.Record)
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			key := tpKey{topic: p.Topic, partition: p.Partition}
			c.observeLag(key, p)
			if len(p.Records) == 0 {
				return
			}
			if prev := perPartition[key]; prev != nil {
				perPartition[key] = append(prev, p.Records...)
			} else {
				perPartition[key] = p.Records[:len(p.Records):len(p.Records)]
			}
		})
		for key, records := range perPartition {
			w := c.worker(key, ctx, handler)
			job := broker.Job{
				Topic: key.topic, Partition: key.partition, Msgs: messages(records),
				Commit: func() error {
					cctx, cancel := context.WithTimeout(w.ctx, commitTimeout)
					defer cancel()
					return c.client.CommitRecords(cctx, records[len(records)-1])
				},
			}
			c.workersMu.Lock()
			w.jobs <- job
			if len(w.jobs) == cap(w.jobs) {
				c.client.PauseFetchPartitions(map[string][]int32{key.topic: {key.partition}})
				w.paused = true
			}
			c.workersMu.Unlock()
		}
		c.client.AllowRebalance()
	}
}

// observeLag records how far behind the high watermark this partition is. An
// empty fetch means caught up; records mean the distance past the last one
// fetched, which is the distance the handler still has to work through.
func (c *Consumer) observeLag(key tpKey, p kgo.FetchTopicPartition) {
	lag := int64(0)
	if n := len(p.Records); n > 0 {
		lag = p.HighWatermark - (p.Records[n-1].Offset + 1)
		if lag < 0 {
			lag = 0
		}
	}
	c.lagMu.Lock()
	c.lag[key] = lag
	c.lagMu.Unlock()
}

// Lag reports records behind the high watermark, summed per topic. Partitions
// that have never been fetched are not counted: reporting them as zero would
// make a consumer that never started look caught up.
func (c *Consumer) Lag() map[string]int64 {
	c.lagMu.Lock()
	defer c.lagMu.Unlock()
	out := make(map[string]int64)
	for key, lag := range c.lag {
		out[key.topic] += lag
	}
	return out
}

// worker returns the partition's queue, creating its worker goroutine on first use.
// Start holds the poll's rebalance gate while selecting this worker.
func (c *Consumer) worker(key tpKey, ctx context.Context, handler broker.Handler) *partitionWorker {
	c.workersMu.Lock()
	defer c.workersMu.Unlock()

	w, ok := c.workers[key]
	if !ok {
		assignment, stop := context.WithCancel(ctx)
		w = &partitionWorker{
			jobs: make(chan broker.Job, c.opts.QueueSize),
			ctx:  assignment,
			stop: stop,
			done: make(chan struct{}),
		}
		c.workers[key] = w
		// Only this worker runs this closure, so an assignment establishes its
		// first offset exactly once, before entering any application handler.
		needsStart := !c.opts.FromEarliest
		go w.run(func(ctx context.Context, job broker.Job) error {
			c.workersMu.Lock()
			if c.workers[key] == w && w.paused && len(w.jobs) < cap(w.jobs) {
				c.resumeLocked(key, w)
			}
			c.workersMu.Unlock()
			if needsStart {
				if _, ok := c.client.CommittedOffsets()[key.topic][key.partition]; !ok {
					first := job.Msgs[0].ID.(*kgo.Record)
					if err := c.anchor(ctx, key, first); err != nil {
						return err
					}
				}
				needsStart = false
			}
			return handler(ctx, job)
		})
	}
	return w
}

// anchor stores the first record's *own* offset. CommitRecords would store
// offset+1, acknowledging work that has not run. Without a durable start, a
// new group resetting to the tail would lose its uncommitted first delivery.
func (c *Consumer) anchor(ctx context.Context, key tpKey, first *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	offsets := map[string]map[int32]kgo.EpochOffset{
		key.topic: {key.partition: {Epoch: first.LeaderEpoch, Offset: first.Offset}},
	}
	var commitErr error
	c.client.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		commitErr = anchorResult(key, resp, err)
	})
	return commitErr
}

func anchorResult(key tpKey, resp *kmsg.OffsetCommitResponse, err error) error {
	if err != nil {
		return err
	}
	// The anchor request contains exactly one topic and partition. Starting
	// at OffsetCommit v10 Kafka replies with its topic ID, not its name.
	if len(resp.Topics) == 1 {
		t := resp.Topics[0]
		if (resp.Version >= 10 || t.Topic == key.topic) && len(t.Partitions) == 1 && t.Partitions[0].Partition == key.partition {
			return kerr.ErrorForCode(t.Partitions[0].ErrorCode)
		}
	}
	return fmt.Errorf("kafka: missing start-offset acknowledgement for %s[%d]", key.topic, key.partition)
}

// The client's pause survives revocation. Clear it before removing the old
// owner, not from a stale worker after the next assignment has started.
func (c *Consumer) resumeLocked(key tpKey, w *partitionWorker) {
	if w.paused {
		c.client.ResumeFetchPartitions(map[string][]int32{key.topic: {key.partition}})
		w.paused = false
	}
}

// revoke stops delivering to the lost partitions and lets their workers finish
// the job in flight. Anything still queued is dropped: those offsets were never
// committed, so the new owner of the partition reads them again. Draining a queue
// we no longer own would only produce duplicate events.
func (c *Consumer) revoke(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
	for topic, partitions := range revoked {
		for _, partition := range partitions {
			key := tpKey{topic: topic, partition: partition}

			c.workersMu.Lock()
			w, ok := c.workers[key]
			if ok {
				c.resumeLocked(key, w)
				delete(c.workers, key)
			}
			c.workersMu.Unlock()
			if !ok {
				continue
			}

			w.stop()
			select {
			case <-w.done:
			case <-ctx.Done():
				logger.L.Warn("rebalance timeout, dropping queued work",
					"topic", topic, "partition", partition)
			}

			c.lagMu.Lock()
			delete(c.lag, key)
			c.lagMu.Unlock()
		}
	}
	if len(revoked) > 0 {
		topics := make([]string, 0, len(revoked))
		for topic := range revoked {
			topics = append(topics, topic)
		}
		logger.L.Info("partitions revoked", "topics", topics)
		if c.opts.OnRevoked != nil {
			c.opts.OnRevoked(topics)
		}
	}
}

// stopAll stops every worker and waits for it. The waiting happens outside the lock:
// a handler still working a job must not be blocked by a rebalance arriving on
// franz-go's goroutine, and it must not be blocked by this one either.
func (c *Consumer) stopAll() {
	c.workersMu.Lock()
	workers := make([]*partitionWorker, 0, len(c.workers))
	for key, w := range c.workers {
		workers = append(workers, w)
		c.resumeLocked(key, w)
		delete(c.workers, key)
	}
	c.workersMu.Unlock()

	for _, w := range workers {
		w.stop()
		<-w.done
	}

	c.lagMu.Lock()
	c.lag = make(map[tpKey]int64)
	c.lagMu.Unlock()
}

func (c *Consumer) Close() error {
	c.client.Close()
	return nil
}

func messages(rs []*kgo.Record) []broker.Message {
	out := make([]broker.Message, 0, len(rs))
	for _, r := range rs {
		out = append(out, broker.Message{
			Topic:       r.Topic,
			Key:         string(r.Key),
			Value:       r.Value,
			Headers:     headers(r),
			PublishTime: r.Timestamp,
			ID:          r,
		})
	}
	return out
}

func headers(r *kgo.Record) map[string]string {
	if len(r.Headers) == 0 {
		return nil
	}
	h := make(map[string]string, len(r.Headers))
	for _, kv := range r.Headers {
		h[kv.Key] = string(kv.Value)
	}
	return h
}

// Producer publishes with every in-sync replica acknowledging, and with key-based
// partitioning.
//
// The ack policy is the family's rather than this service's: one producer serves the
// gateway, the risk engine and trading, and a per-topic or per-service setting is not
// something Kafka offers at this level. It is written down in NewProducer rather than
// inherited from the library's default (docs/adr/fxts_common/0011).
//
// The partitioner hashes the record key, which for the commands the service
// sends is the account_id. That is what keeps one account's commands in the
// order they were produced, so a close reaches trading before the next tick's
// re-send of the same decision.
type Producer struct {
	client *kgo.Client

	// verified is the set of topics Gate confirmed exist. A message naming a topic
	// outside it is refused before the broker is contacted, so this producer never
	// asks for a topic — which is the only way the rule holds whatever the cluster
	// is configured to do (broker.Topics).
	verified *broker.Topics
}

// NewProducer connects a producer that publishes only to the topics verified — the
// ones Gate confirmed already exist (docs/adr/fxts_common/0003).
//
// Refusing locally rather than relying on the cluster's auto-creation setting is
// the difference between the service not creating topics and not being the one
// that happens to create them: auto-creation is a broker-wide setting that nobody
// here owns, and a topic the service publishes to that does not exist is a
// misconfiguration whose honest answer is an error, not a new empty topic nobody
// consumes (docs/adr/fxts_common/0003).
func NewProducer(brokers []string, verified *broker.Topics) (*Producer, error) {
	if verified == nil {
		return nil, errors.New("kafka: producer needs the topics Gate verified")
	}
	var partitioner kgo.Partitioner = keyHashPartitioner{}
	if verified.Experiment() != nil {
		partitioner = kgo.ManualPartitioner()
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		// Written down rather than inherited: this is the family's ack policy, and
		// it is what franz-go's idempotent writes require (docs/adr/fxts_common/0011).
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(10*time.Second),
		kgo.ProducerLinger(time.Millisecond),
		kgo.RequestTimeoutOverhead(10*time.Second),
		kgo.RetryBackoffFn(func(attempt int) time.Duration {
			d := time.Duration(1<<uint(attempt)) * 50 * time.Millisecond
			if d > 2*time.Second {
				d = 2 * time.Second
			}
			return d
		}),
		kgo.RecordPartitioner(partitioner),
	)
	if err != nil {
		return nil, err
	}
	return &Producer{client: client, verified: verified}, nil
}

// Produce sends every message and waits for the broker to acknowledge them.
//
// The caller leaves the offsets uncommitted on a failure, so the same decision is
// re-made from the same records: no internal retry means no half-sent burst. A
// message naming a topic Gate did not verify fails the whole burst before the
// broker is contacted — sending part of a stopped-out account's closes to a topic
// nobody created would be worse than sending none of them.
func (p *Producer) Produce(ctx context.Context, msgs []broker.Message) error {
	recs, err := p.records(msgs)
	if err != nil {
		return err
	}
	return p.client.ProduceSync(ctx, recs...).FirstErr()
}

func (p *Producer) records(msgs []broker.Message) ([]*kgo.Record, error) {
	recs := make([]*kgo.Record, 0, len(msgs))
	for _, m := range msgs {
		if !p.verified.Has(m.Topic) {
			return nil, fmt.Errorf("kafka: produce %s: %w", m.Topic, broker.ErrTopicNotVerified)
		}
		r := &kgo.Record{Topic: m.Topic, Key: []byte(m.Key), Value: m.Value}
		if profile := p.verified.Experiment(); profile != nil {
			part, err := profile.Partition(m.Topic, m.Key)
			if err != nil {
				return nil, err
			}
			r.Partition = int32(part)
		}
		for k, v := range m.Headers {
			r.Headers = append(r.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
		recs = append(recs, r)
	}
	return recs, nil
}

func (p *Producer) Close() error {
	p.client.Close()
	return nil
}

// keyHashPartitioner routes a key to a stable partition. Consistency is what
// matters here, not matching any client's hash function: this family owns both
// ends and trading's partitioner is the same shape.
type keyHashPartitioner struct{}

func (keyHashPartitioner) ForTopic(string) kgo.TopicPartitioner { return keyHashPartitioner{} }

func (keyHashPartitioner) RequiresConsistency(*kgo.Record) bool { return true }

func (keyHashPartitioner) Partition(r *kgo.Record, n int) int {
	if n <= 0 {
		return 0
	}
	if len(r.Key) == 0 {
		// No key: any partition is fine, and a stable one is nicer than random.
		return int(fnv32(nil) % uint32(n))
	}
	return int(fnv32(r.Key) % uint32(n))
}

func fnv32(b []byte) uint32 {
	h := fnv.New32a()
	_, _ = h.Write(b)
	return h.Sum32()
}
