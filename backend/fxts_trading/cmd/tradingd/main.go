// Command tradingd is the trading service.
//
// It consumes fx.orders, fx.accounts and fx.quotes, applies every command to
// Postgres in batches, and publishes the outcome of each command to fx.trades.
// The broker is chosen by MQ_KIND: both implementations are compiled in, so the
// binary deployed to Kafka and the one deployed to Pulsar are the same binary
// (docs/adr/fxts_common/0002).
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/broker/kafka"
	"github.com/kurotail/fxts/backend/fxts_common/broker/pulsar"
	"github.com/kurotail/fxts/backend/fxts_common/debug"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_trading/internal/config"
	"fxts_trading/internal/exec"
	"fxts_trading/internal/metrics"
	"fxts_trading/internal/repo"
)

// shutdownBudget is how long a signal gets: engines finish the commands they have
// already read, commits land, and the broker connections close. Work an engine
// could not finish stays unacknowledged, which is why the budget is a latency
// allowance rather than a correctness one.
const shutdownBudget = 10 * time.Second

// metricsInterval is how often process-wide gauges refresh. Pool sizes have no
// worker to report them, so without a ticker they read as zero forever.
const metricsInterval = 5 * time.Second

// runtime is everything the process owns, so shutdown is one function whose order
// is readable rather than a defer stack nobody can see.
type runtime struct {
	db       *repo.DB
	producer broker.Producer
	quotes   *exec.QuoteWorker

	// commandTopics pairs each command engine with the consumer that feeds it,
	// in the same order, so a shutdown cannot mix a partition's worker with the
	// wrong subscription.
	commandTopics []commandTopic
	quoteConsumer broker.Consumer
}

type commandTopic struct {
	consumer broker.Consumer
	engine   *exec.Engine
}

func main() {
	if err := config.Load(); err != nil {
		logger.L.Error("startup failed", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rt, err := build(ctx)
	if err != nil {
		logger.L.Error("startup failed", "err", err)
		os.Exit(1)
	}
	defer rt.close()

	logger.L.Info("tradingd started",
		"broker", config.Platform.BrokerKind,
		"instance", config.InstanceID,
		"orders", config.TopicOrders,
		"accounts", config.TopicAccount,
		"quotes", config.TopicQuotes,
		"trades", config.TopicTrades,
		"batch_msgs", config.BatchMaxMsgs,
		"batch_age", config.BatchMaxAge,
		"db_max_conns", config.MaxConns,
	)

	srv := debug.New(config.Platform.Host, config.Platform.DebugPort, metrics.Registry)

	g, gctx := errgroup.WithContext(ctx)
	for _, ct := range rt.commandTopics {
		ct := ct
		g.Go(func() error { return ct.engine.Run(gctx) })
		g.Go(func() error { return ct.consumer.Start(gctx, ct.engine.Handle) })
	}
	g.Go(func() error { return rt.quoteConsumer.Start(gctx, rt.quotes.Handle) })
	g.Go(func() error { return srv.Serve(gctx, shutdownBudget) })
	g.Go(func() error {
		debug.Observe(gctx, metricsInterval, func() {
			rt.db.ObservePool()
		})
		return nil
	})

	debug.SetReady(true)
	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		logger.L.Error("run failed", "err", err)
		os.Exit(1)
	}
	logger.L.Info("tradingd stopped")
}

// topicList is every name this process publishes to or subscribes: the four topics
// of the contract, plus the dead-letter topics of the three it reads. It is what the
// broker gate checks before anything connects, so a stack with a missing topic is a
// startup failure that names it rather than a service that accepts commands and
// answers into nowhere (docs/adr/fxts_common/0003).
func topicList() []string {
	topics := []string{config.TopicOrders, config.TopicAccount, config.TopicQuotes, config.TopicTrades}
	for _, t := range []string{config.TopicOrders, config.TopicAccount, config.TopicQuotes} {
		topics = append(topics, wire.DLQTopic(t))
	}
	return topics
}

// brokerGate asks the transport named by MQ_KIND whether the broker answers and
// whether those topics already exist. Nothing here creates a topic: the partition
// counts are part of the contract, so they belong to the one-shot in compose.yaml
// rather than to a client fetch that would make a 1-partition topic.
func brokerGate(ctx context.Context, topics []string) (*broker.Topics, error) {
	switch {
	case config.Platform.IsKafka():
		return kafka.GateProfile(ctx, config.Platform.KafkaBrokers, topics, config.Platform.Experiment)
	case config.Platform.IsPulsar():
		return pulsar.GateProfile(ctx, config.Platform.PulsarAdminURL, topics, config.Platform.Experiment)
	}
	return nil, fmt.Errorf("tradingd: unsupported MQ_KIND %q", config.Platform.BrokerKind)
}

// build connects the database and the broker, then wires one engine per command
// topic. Nothing runs yet: main starts everything.
func build(ctx context.Context) (*runtime, error) {
	quotes := quote.NewCache()

	verified, err := brokerGate(ctx, topicList())
	if err != nil {
		return nil, err
	}

	db, err := repo.Open(ctx, config.DatabaseURL, config.MaxConns)
	if err != nil {
		return nil, err
	}

	rt := &runtime{db: db}
	if err := rt.buildBroker(quotes, db, verified); err != nil {
		rt.close()
		return nil, err
	}
	return rt, nil
}

// buildBroker chooses the adapter. The two kinds differ in how a partition or a key
// reaches a worker, and agree on the two facts the engine depends on: a command
// topic is split across instances, and fx.quotes is read whole by this one.
//
// Each consumer is built with the set the gate verified, so neither can subscribe a
// name nobody created (docs/adr/fxts_common/0003).
func (rt *runtime) buildBroker(quotes *quote.Cache, db *repo.DB, verified *broker.Topics) error {
	switch {
	case config.Platform.IsKafka():
		return rt.buildKafka(quotes, db, verified)
	case config.Platform.IsPulsar():
		return rt.buildPulsar(quotes, db, verified)
	}
	return fmt.Errorf("tradingd: unsupported MQ_KIND %q", config.Platform.BrokerKind)
}

func (rt *runtime) buildKafka(quotes *quote.Cache, db *repo.DB, verified *broker.Topics) error {
	producer, err := kafka.NewProducer(config.Platform.KafkaBrokers, verified)
	if err != nil {
		return err
	}
	rt.producer = producer

	// Command topics: one shared group, so partitions split across instances and
	// every partition has exactly one worker. Nothing per-account is kept in
	// memory, so a rebalance costs only the in-flight work that has to be read
	// again — no stale state to drop, and no instance whose answers differ from
	// another's because of what it happened to cache.
	for _, topic := range []string{config.TopicOrders, config.TopicAccount} {
		group := config.GroupOrders
		if topic == config.TopicAccount {
			group = config.GroupAccount
		}
		c, err := kafka.NewConsumer(kafka.ConsumerOptions{
			Brokers:   config.Platform.KafkaBrokers,
			Group:     group,
			Topics:    []string{topic},
			Verified:  verified,
			MaxPoll:   config.BatchMaxMsgs,
			QueueSize: jobQueueSize(),
		})
		if err != nil {
			return err
		}
		rt.commandTopics = append(rt.commandTopics, commandTopic{
			consumer: c,
			engine:   newEngine(quotes, producer, db, topic),
		})
	}

	// Quotes: a group named per instance, which is how broadcast works on Kafka.
	// From the earliest offset, so a restarting instance is priced before it
	// accepts a command instead of answering NO_QUOTE until the next tick.
	qc, err := kafka.NewConsumer(kafka.ConsumerOptions{
		Brokers:      config.Platform.KafkaBrokers,
		Group:        config.GroupQuotes,
		Topics:       []string{config.TopicQuotes},
		Verified:     verified,
		FromEarliest: true,
		MaxPoll:      config.QuoteQueueMax,
		QueueSize:    quoteJobs(),
	})
	if err != nil {
		return err
	}
	rt.quoteConsumer = qc
	rt.quotes = &exec.QuoteWorker{Quotes: quotes, Producer: producer, MaxSkew: config.CmdMaxSkew}
	return nil
}

func (rt *runtime) buildPulsar(quotes *quote.Cache, db *repo.DB, verified *broker.Topics) error {
	producer, err := pulsar.NewProducer(config.Platform.PulsarURL, verified)
	if err != nil {
		return err
	}
	rt.producer = producer

	// KeyShared routes a message key — the account id — to exactly one consumer,
	// which is what keeps one account's commands in order. This client has no
	// Broadcast subscription type, so broadcast is a subscription name that only
	// this instance uses: docs/adr/fxts_trading/0004-quote-fan-out-is-broadcast.md.
	for _, topic := range []string{config.TopicOrders, config.TopicAccount} {
		sub := config.GroupOrders
		if topic == config.TopicAccount {
			sub = config.GroupAccount
		}
		c, err := pulsar.NewConsumer(pulsar.ConsumerOptions{
			URL:          config.Platform.PulsarURL,
			AdminURL:     config.Platform.PulsarAdminURL,
			Topic:        topic,
			Verified:     verified,
			Subscription: sub,
			KeyShared:    true,
			ReceiverSize: config.BatchMaxMsgs,
		})
		if err != nil {
			return err
		}
		rt.commandTopics = append(rt.commandTopics, commandTopic{
			consumer: c,
			engine:   newEngine(quotes, producer, db, topic),
		})
	}

	qc, err := pulsar.NewConsumer(pulsar.ConsumerOptions{
		URL:          config.Platform.PulsarURL,
		AdminURL:     config.Platform.PulsarAdminURL,
		Topic:        config.TopicQuotes,
		Verified:     verified,
		Subscription: config.GroupQuotes,
		FromEarliest: true,
		ReceiverSize: config.QuoteQueueMax,
	})
	if err != nil {
		return err
	}
	rt.quoteConsumer = qc
	rt.quotes = &exec.QuoteWorker{Quotes: quotes, Producer: producer, MaxSkew: config.CmdMaxSkew}
	return nil
}

func newEngine(quotes *quote.Cache, producer broker.Producer,
	db *repo.DB, topic string) *exec.Engine {

	return exec.NewEngine(exec.Engine{
		Applier:        db,
		Producer:       producer,
		Quotes:         quotes,
		Topic:          topic,
		Trades:         config.TopicTrades,
		MaxMsgs:        config.BatchMaxMsgs,
		MaxAge:         config.BatchMaxAge,
		Retries:        config.RetryAttempts,
		TxTimeout:      config.TxTimeout,
		QuoteMaxAge:    config.QuoteMaxAge,
		CmdMaxAge:      config.CmdMaxAge,
		CmdMaxSkew:     config.CmdMaxSkew,
		ShutdownBudget: shutdownBudget,
	})
}

// jobQueueSize is how many polls of work may wait for a partition worker. The
// bound is QUEUE_MAX_MSGS expressed in Jobs, because a Job is one MaxPoll worth of
// records: the limit is on messages, not on queue entries.
func jobQueueSize() int {
	n := config.QueueMaxMsgs / config.BatchMaxMsgs
	if n < 1 {
		return 1
	}
	return n
}

// quoteJobs bounds the quote queue the same way. One Job is one batch message, and
// a queue of a few of them is plenty: the handler applies and acknowledges.
func quoteJobs() int {
	n := config.QuoteQueueMax / config.BatchMaxMsgs
	if n < 1 {
		return 1
	}
	return n
}

// close releases the broker before the database. Engines have stopped by the time
// main gets here; a producer that vanished mid-flush would lose status messages,
// not rows.
func (rt *runtime) close() {
	if rt.quoteConsumer != nil {
		_ = rt.quoteConsumer.Close()
	}
	for _, ct := range rt.commandTopics {
		_ = ct.consumer.Close()
	}
	if rt.producer != nil {
		_ = rt.producer.Close()
	}
	if rt.db != nil {
		rt.db.Close()
	}
}
