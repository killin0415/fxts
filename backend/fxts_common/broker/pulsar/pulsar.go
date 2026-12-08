// Package pulsar implements broker.Consumer and broker.Producer on Pulsar.
//
// Two consumer shapes matter here, and they are the same two Kafka uses here:
//
//   - fx.trades joins one shared subscription, so the book's events are split
//     across whoever is subscribed and one account's events stay in order under
//     Key_Shared routing, which keys by account_id;
//   - fx.quotes joins a subscription named after the instance, so the process
//     has its own cursor over the whole topic and receives every quote batch. The
//     Go client has no Broadcast subscription type, so broadcast is a subscription
//     name nobody else uses — the same trick the per-instance Kafka group is.
//
// Messages are acknowledged by the handler, after the work it was given: the same
// rule Kafka's manual commits enforce. A message the broker was never told about
// comes back, and the service tolerates that — applying the same event twice
// changes nothing, and a re-sent FORCE_CLOSE carries the close_id trading
// deduplicates on.
//
// Two things this client cannot report come from the broker's admin API instead:
// whether a topic exists (Gate) and how far behind a subscription is (Lag).
package pulsar

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	pulsarlog "github.com/apache/pulsar-client-go/pulsar/log"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

// clientOptions is what every Pulsar client in the process uses. The Logger
// matters: without it the client writes through its own logrus logger, in a shape
// LOG_LEVEL does not control, which on a busy deploy means a second, unthrottled
// stream of connection lines next to the service's own.
func clientOptions(url string) pulsar.ClientOptions {
	return pulsar.ClientOptions{
		URL:                     url,
		Logger:                  pulsarlog.NewLoggerWithSlog(logger.L),
		ConnectionTimeout:       10 * time.Second,
		OperationTimeout:        10 * time.Second,
		KeepAliveInterval:       30 * time.Second,
		MaxConnectionsPerBroker: 4,
	}
}

// ConsumerOptions configures one subscription on one topic.
type ConsumerOptions struct {
	// URL is the pulsar:// endpoint.
	URL string
	// AdminURL is the broker's HTTP admin endpoint, which is where this
	// subscription's backlog comes from. It is required: without it
	// the consumer lag metric has no Pulsar number to report, and a stalled
	// fx.trades consumer is the quiet failure that metric exists to catch.
	AdminURL string
	Topic    string
	// Verified is the set of topics Gate confirmed exist. Subscribing to a name
	// outside it is refused here rather than sent to the broker: Pulsar answers a
	// subscribe to a topic that does not exist by creating it, so this is the only
	// place that rule can be enforced (broker.Topics).
	Verified *broker.Topics
	// Subscription is shared for fx.trades and per-instance for fx.quotes, which
	// is the whole difference between splitting a topic and broadcasting one.
	Subscription string
	// KeyShared routes a message key — the account_id on fx.trades — to exactly
	// one consumer. Quote subscriptions leave it false: one cursor, whole topic.
	KeyShared bool
	// FromEarliest reads the topic from its start on first subscribe. Quotes want
	// that: prices are absolute and last-wins makes a replay harmless, so starting
	// at the beginning means the first pass has prices rather than a book full of
	// Unpriced accounts. Events do not — a replay of close deltas would credit the
	// same balance twice against a snapshot that already contains them.
	FromEarliest bool
	// ReceiverSize bounds what this client holds before the broker stops
	// dispatching. Full means the backlog stays on the broker, which is the
	// intended failure mode: lag grows rather than memory.
	ReceiverSize int
	// LagInterval is how often the admin API is asked for this subscription's
	// backlog. Defaults to lagPollInterval.
	LagInterval time.Duration
	// OnDisconnected runs when the client stops receiving and reports why. This
	// service uses it to reconcile immediately: its state comes from the snapshot
	// plus events, not from partition ownership, so a gap in what it heard must
	// not leave the accounts that came through that gap undecided. It stands in
	// for Kafka's OnRevoked, which the Go client has no equivalent of for a
	// Key_Shared subscription.
	OnDisconnected func()
}

// defaultReceiverSize is the transport-side bound when the caller names none. It
// matches the client's own default, so leaving it unset changes nothing; naming
// it keeps the bound visible in this file rather than hidden in a dependency.
const defaultReceiverSize = 1000

// receiveRetryWait pauses between failed receives. A broker that is down is
// reconnecting on its own inside the client, and spinning here against it would
// spend the CPU the reconnect needs.
const receiveRetryWait = 200 * time.Millisecond

// lagPollInterval is how often a consumer asks the admin API for its backlog. It
// is slower than the metrics scrape on purpose: the number is an operator's
// warning that a consumer has stalled, not an input to any decision, and a
// partitioned topic's stats call is not free for the broker to answer.
const lagPollInterval = 10 * time.Second

// consumerHandle is the part of a Pulsar consumer this adapter uses. The client's
// own interface offers twenty-odd methods — cumulative acks, seeks, transactions,
// un-subscribing — and a service that acknowledges one message after deciding
// what it carried uses three of them. Naming those three, with the client's own
// signatures so pulsar.Consumer satisfies it unchanged, is what lets the receive
// loop be tested without a broker.
type consumerHandle interface {
	Receive(context.Context) (pulsar.Message, error)
	AckID(pulsar.MessageID) error
	Nack(pulsar.Message)
	Close()
}

// producerHandle is the part of a producer this adapter uses: one acknowledged
// send, and closing it.
type producerHandle interface {
	Send(context.Context, *pulsar.ProducerMessage) (pulsar.MessageID, error)
	Close()
}

// Consumer is one Pulsar subscription over one topic. It delivers one Job per
// message: the batching that bounds a pass lives above the transport, in the
// engine's own coalescing of queued quote requests.
type Consumer struct {
	client   pulsar.Client
	consumer consumerHandle
	admin    *admin

	// topic is the name the service was configured with. The client reports a
	// partitioned topic as `…-partition-3`, while the engine keys its log lines and
	// metric labels on the topic it was told to consume, so that name is what a Job
	// carries. Which partition a message came from is the client's business under
	// Shared and Key_Shared subscriptions, so Job.Partition stays -1.
	topic        string
	name         TopicName
	subscription string

	lagInterval    time.Duration
	onDisconnected func()

	// lag is this subscription's backlog as the admin API last reported it. The
	// last value is kept across a failed poll: a poll that cannot answer is not
	// evidence that the consumer caught up.
	lag   map[string]int64
	lagMu sync.Mutex

	closed atomic.Bool
}

// nackRedeliveryDelay is how long the broker waits before sending a nacked message
// again. This adapter nacks only when the handler could not finish, so the delay is
// a pause before the same work is tried again rather than a retry policy: a failure
// worth retrying is a failure the engine already retries by not committing.
const nackRedeliveryDelay = 10 * time.Second

// consumerOptions is the subscription the service asks the broker for. The two
// subscriptions differ in two settings and nothing else: the type, which decides
// whether a message's key routes to exactly one consumer or one cursor reads the
// whole topic, and where a brand-new subscription starts.
//
// The remaining settings are the acknowledgment model made concrete. Acking one
// message is what Job.Commit does, so AckWithResponse has to be on: without it the
// client swallows an ack the broker refused, Commit reports success, and the cursor
// of a decision the process made is quietly never moved.
func consumerOptions(o ConsumerOptions) pulsar.ConsumerOptions {
	size := o.ReceiverSize
	if size <= 0 {
		size = defaultReceiverSize
	}

	opts := pulsar.ConsumerOptions{
		Topic:                       o.Topic,
		SubscriptionName:            o.Subscription,
		Type:                        pulsar.Shared,
		ReceiverQueueSize:           size,
		NackRedeliveryDelay:         nackRedeliveryDelay,
		SubscriptionInitialPosition: pulsar.SubscriptionPositionLatest,
		AckWithResponse:             true,
	}
	keyShared := o.KeyShared
	if p := o.Verified.Experiment(); p != nil {
		n, _ := p.Count(o.Topic) // GateProfile already checked the topic
		keyShared = false
		if n == 1 {
			opts.Type = pulsar.Exclusive
		} else if p.OrderMode == "Key_Shared" {
			keyShared = true
		} else {
			opts.Type = pulsar.Failover
		}
	}
	if keyShared {
		opts.Type = pulsar.KeyShared
		// Auto-split keeps one key's messages in publish order on one consumer.
		// Ordering is still best-effort across a rebalance, which is why trading's
		// transaction — not the subscription — decides what a close means.
		opts.KeySharedPolicy = &pulsar.KeySharedPolicy{
			Mode: pulsar.KeySharedPolicyModeAutoSplit,
		}
	}
	if o.FromEarliest {
		opts.SubscriptionInitialPosition = pulsar.SubscriptionPositionEarliest
	}
	return opts
}

// NewConsumer subscribes, which creates the subscription if it does not exist
// yet. Nothing is received until Start, so a subscription that exists before the
// decision loop is running holds its backlog on the broker rather than in here.
//
// A topic that Gate did not verify is refused before a client is built: on Pulsar
// a subscribe to a name nobody created creates that name, and the service is not
// the one that creates topics.
func NewConsumer(o ConsumerOptions) (*Consumer, error) {
	name, err := ParseTopic(o.Topic)
	if err != nil {
		return nil, err
	}
	if o.AdminURL == "" {
		return nil, fmt.Errorf("pulsar: admin URL is required to report %s's backlog for %s", o.Subscription, name)
	}
	if !o.Verified.Has(o.Topic) {
		return nil, fmt.Errorf("pulsar: subscribe %s as %s: %w", name, o.Subscription, broker.ErrTopicNotVerified)
	}
	interval := o.LagInterval
	if interval <= 0 {
		interval = lagPollInterval
	}

	client, err := pulsar.NewClient(clientOptions(o.URL))
	if err != nil {
		return nil, fmt.Errorf("pulsar: client: %w", err)
	}

	consumer, err := client.Subscribe(consumerOptions(o))
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("pulsar: subscribe %s as %s: %w", name, o.Subscription, err)
	}

	a := newAdmin(o.AdminURL)
	a.readOnlyMetadata = o.Verified.Experiment() != nil
	return &Consumer{
		client:         client,
		consumer:       consumer,
		admin:          a,
		topic:          o.Topic,
		name:           name,
		subscription:   o.Subscription,
		lagInterval:    interval,
		onDisconnected: o.OnDisconnected,
		lag:            make(map[string]int64),
	}, nil
}

// Start receives until ctx is cancelled, delivering one Job per message in arrival
// order. It returns when the loop stops: on a cancelled context, or once the
// consumer has been closed.
//
// A blocked handler stops this receive loop, which stops the client asking the
// broker for more — the backlog grows on the broker and shows up as
// the consumer lag metric rather than as memory here.
func (c *Consumer) Start(ctx context.Context, handler broker.Handler) error {
	go c.pollLag(ctx)

	for {
		msg, err := c.consumer.Receive(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if c.closed.Load() {
				return nil
			}
			// Receive failures are transient — broker lookup, connection — and the
			// client reconnects by itself. Whatever it could not deliver during the
			// gap is worth reconciling now rather than at the next tick, because a
			// balance the process never heard about is a book that is wrong until
			// SYNC_INTERVAL says otherwise.
			logger.L.Warn("pulsar receive failed", "topic", c.topic, "subscription", c.subscription, "err", err)
			if c.onDisconnected != nil {
				c.onDisconnected()
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(receiveRetryWait):
			}
			continue
		}

		id := msg.ID()
		job := broker.Job{
			Topic:     c.topic,
			Partition: -1,
			Msgs:      []broker.Message{message(c.topic, msg)},
			// Acknowledging after the handler has finished its work — and, for a
			// quote batch, after the closes it produced were published — is what
			// makes a crash between the decision and the ack a redelivery rather
			// than a lost decision.
			Commit: func() error { return c.consumer.AckID(id) },
		}
		if err := handler(ctx, job); err != nil {
			// The handler did not finish, so the message was not acknowledged.
			// Nacking asks the broker to send it again after the redelivery delay,
			// which is the Pulsar shape of leaving Kafka's offsets uncommitted.
			logger.L.Warn("handler failed, message left unacknowledged",
				"topic", job.Topic, "subscription", c.subscription, "err", err)
			c.consumer.Nack(msg)
		}
	}
}

// Lag reports this subscription's backlog under the topic name the service was
// configured with. A subscription the broker has never named is absent rather
// than zero: a consumer that never subscribed must not read as caught up.
func (c *Consumer) Lag() map[string]int64 {
	c.lagMu.Lock()
	defer c.lagMu.Unlock()
	out := make(map[string]int64, len(c.lag))
	for topic, lag := range c.lag {
		out[topic] = lag
	}
	return out
}

// pollLag asks the admin API for this subscription's backlog until ctx ends. It
// starts with one poll rather than waiting a full interval, so a consumer that
// stalled immediately after starting shows up on the next scrape.
func (c *Consumer) pollLag(ctx context.Context) {
	ticker := time.NewTicker(c.lagInterval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return
		}
		c.observeLag(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Consumer) observeLag(ctx context.Context) {
	backlog, ok, err := c.admin.backlog(ctx, c.name, c.subscription)
	if err != nil {
		// A failed poll keeps the last number. Zero here would be the wrong
		// reading of a broker that could not be asked.
		logger.L.Warn("pulsar backlog read failed", "topic", c.topic, "subscription", c.subscription, "err", err)
		return
	}
	if !ok {
		// The subscription is not in the topic's stats yet — it is created by the
		// subscribe, so this only happens on a broker that has not answered for it.
		logger.L.Debug("pulsar subscription not in topic stats yet",
			"topic", c.topic, "subscription", c.subscription)
		return
	}

	c.lagMu.Lock()
	c.lag[c.topic] = backlog
	c.lagMu.Unlock()
}

// message turns a delivered message into the seam's shape. The topic is the one
// the service was configured with rather than the client's `…-partition-3` name,
// because the engine keys its log lines and metric labels on what it was told to
// consume.
func message(topic string, msg pulsar.Message) broker.Message {
	return broker.Message{
		Topic:       topic,
		Key:         msg.Key(),
		Value:       msg.Payload(),
		Headers:     msg.Properties(),
		PublishTime: msg.PublishTime(),
		ID:          msg.ID(),
	}
}

func (c *Consumer) Close() error {
	// Closing once, and reporting success the second time: the consuming service closes a
	// consumer on an error path and again on the way out, and Kafka's client treats
	// that as a no-op. A Pulsar consumer asked twice would be closing a connection
	// the broker has already been told about, so the flag that already distinguishes
	// a shutdown from a broker failure decides this too.
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	c.consumer.Close()
	if c.client != nil {
		c.client.Close()
		c.client = nil
	}
	return nil
}

// Producer publishes with broker-acknowledged sends, batched lightly so the burst
// one pass produces becomes a few requests rather than one per close.
//
// This client binds a producer to exactly one topic, while broker.Message carries
// its own topic and the seam stays transport-agnostic above it. So a producer is
// created the first time a message names a topic and reused after that — the same
// shape trading's adapter uses. Creating it here rather than at startup keeps a
// topic nobody has needed yet from being a startup dependency; its failure is an
// ordinary produce failure, which the caller already reports and retries on the
// next pass.
type Producer struct {
	client pulsar.Client

	// verified is the set of topics Gate confirmed exist. A topic outside it is
	// refused here, before the broker is contacted, because Pulsar answers a
	// producer for a name nobody created by creating it and this client offers no
	// way to decline (broker.Topics).
	verified *broker.Topics

	// create binds a producer to a topic. It is a field rather than a call on the
	// client because that call needs a broker: everything this adapter decides
	// about producers — caching one per topic, and dropping only the ones the
	// client gave up on — is decided here, and a unit test has to be able to watch
	// those decisions.
	create  func(pulsar.ProducerOptions) (producerHandle, error)
	mu      sync.Mutex
	byTopic map[string]producerHandle
}

// NewProducer connects a producer that publishes only to the topics verified —
// the ones Gate confirmed already exist (docs/adr/fxts_common/0003). Without that set there is
// nothing safe to publish to, so building one is an error rather than a producer
// that conjures topics on its first send.
func NewProducer(url string, verified *broker.Topics) (*Producer, error) {
	if verified == nil {
		return nil, errors.New("pulsar: producer needs the topics Gate verified")
	}
	client, err := pulsar.NewClient(clientOptions(url))
	if err != nil {
		return nil, fmt.Errorf("pulsar: client: %w", err)
	}
	return &Producer{
		client:   client,
		verified: verified,
		create:   func(o pulsar.ProducerOptions) (producerHandle, error) { return client.CreateProducer(o) },
		byTopic:  map[string]producerHandle{},
	}, nil
}

func producerOptions(topic string) pulsar.ProducerOptions {
	// Nothing here can stop the broker from creating a topic on this producer's
	// first use: pulsar-client-go v0.21.0 has no field for it, and the decision
	// belongs to the namespace's policy — which also decides the topic's type, so
	// a topic conjured here would come out non-partitioned. Producer's verified set
	// is what keeps that path from ever being reached.
	return pulsar.ProducerOptions{
		Topic:                   topic,
		SendTimeout:             5 * time.Second,
		MaxPendingMessages:      1000,
		BatchingMaxPublishDelay: time.Millisecond,
		BatchingMaxMessages:     100,
		// Fail when the pending queue is full rather than wait inside it. The
		// caller is the single decision loop, and a pass that waits on a broker
		// that is not accepting is a pass that stops pricing accounts. Failing
		// leaves the batch unacknowledged, so the same decision is re-made from
		// the same records — which is the recovery the service already has.
		DisableBlockIfQueueFull: true,
	}
}

// producerFor returns the producer bound to topic, creating it on first use and
// reusing it after that. A topic Gate did not verify is refused here without
// asking the broker, which is the difference between the service publishing to a
// topic and creating one. A producer the client gave up on is not returned here:
// Produce drops those with forget, and only those, so the next send of that topic
// reaches a fresh producer.
//
// target may be a physical partition, but only the mapped path below derives it.
func (p *Producer) producerFor(topic, target string) (producerHandle, error) {
	if topic == "" {
		return nil, errors.New("pulsar: message carries no topic")
	}
	if !p.verified.Has(topic) {
		return nil, fmt.Errorf("pulsar: %s: %w", topic, broker.ErrTopicNotVerified)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.create == nil {
		return nil, errors.New("pulsar: producer closed")
	}
	if pr, ok := p.byTopic[target]; ok {
		return pr, nil
	}
	opts := producerOptions(target)
	if profile := p.verified.Experiment(); profile != nil && profile.OrderMode == "Key_Shared" {
		opts.BatcherBuilderType = pulsar.KeyBasedBatchBuilder
	}
	pr, err := p.create(opts)
	if err != nil {
		return nil, fmt.Errorf("pulsar: producer for %s: %w", topic, err)
	}
	p.byTopic[target] = pr
	return pr, nil
}

// forget drops topic's cached producer so the next send creates a fresh one.
func (p *Producer) forget(topic string) {
	p.mu.Lock()
	delete(p.byTopic, topic)
	p.mu.Unlock()
}

// producerGone reports the errors that mean there is no producer left to keep
// using: the client closed it because the broker says the topic is not there, or
// it is closed. Anything else — a topic momentarily fenced, a connection lost, a
// full pending queue — the client works through by itself, and replacing the
// producer would throw away its reconnect and whatever is still queued in it.
func producerGone(err error) bool {
	return errors.Is(err, pulsar.ErrTopicNotfound) || errors.Is(err, pulsar.ErrProducerClosed)
}

// Produce sends every message once, on the topic the message names, and returns
// the first send error. Every message is still sent after a send failure, as on
// Kafka: an account stopped out has every position closed in one burst, and a burst
// that stopped at the first error would close half an account.
//
// A topic Gate did not verify is the exception, and it fails the whole burst before
// anything is sent — the same rule as on Kafka. Half a burst is not half a decision
// here: the messages that would have gone out are the same account's other closes,
// and the caller re-decides the unacked records, so a partial send means the same
// closes sent twice rather than an account closed once.
//
// The caller leaves the batch unacknowledged on a failure, so the same decision is
// re-made from the same records. There is no retry in here.
func (p *Producer) Produce(ctx context.Context, msgs []broker.Message) error {
	var targets []string
	profile := p.verified.Experiment()
	if profile != nil {
		targets = make([]string, len(msgs))
	}
	for i, m := range msgs {
		if m.Topic == "" {
			// A wiring mistake, not a topic nobody created: it says the caller
			// built a message without saying where it goes.
			return errors.New("pulsar: message carries no topic")
		}
		if !p.verified.Has(m.Topic) {
			return fmt.Errorf("pulsar: produce %s: %w", m.Topic, broker.ErrTopicNotVerified)
		}
		if profile != nil {
			part, err := profile.Partition(m.Topic, m.Key)
			if err != nil {
				return err
			}
			name, err := ParseTopic(m.Topic)
			if err != nil {
				return err
			}
			targets[i] = name.partition(part).String()
		}
	}
	var firstErr error
	for i, m := range msgs {
		target := m.Topic
		if profile != nil {
			target = targets[i]
		}
		pr, err := p.producerFor(m.Topic, target)
		if err == nil {
			_, err = pr.Send(ctx, &pulsar.ProducerMessage{
				Key:        m.Key,
				Payload:    m.Value,
				Properties: m.Headers,
			})
			if err != nil && producerGone(err) {
				p.forget(target)
			}
		}
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (p *Producer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pr := range p.byTopic {
		pr.Close()
	}
	p.byTopic = map[string]producerHandle{}
	if p.client != nil {
		p.client.Close()
		p.client = nil
	}
	// Cleared so a send after Close reports the producer as closed rather than
	// reaching a client the client library has already torn down.
	p.create = nil
	return nil
}
