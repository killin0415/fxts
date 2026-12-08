// Package config loads trading's process configuration from the environment.
//
// The platform settings — broker kind and endpoints, topic names, the operational
// address — are fxts_common's config.Platform, so all three services read the same
// variables by the same rules and a value one service accepts cannot mean something
// else in another (docs/adr/fxts_common/0006). What stays here is what belongs to
// this service alone: the batch shape, the transaction timeout, and the age and skew
// guards a command is judged by. Those stay here precisely because no other service
// has a batch.
package config

import (
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/config"
	"github.com/kurotail/fxts/backend/fxts_common/env"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

var (
	// Platform is the shared settings: the broker kind and endpoints, the topic
	// names, the operational address. main reads it, and hands the topic names to
	// the broker gate before it connects anything.
	Platform config.Platform

	// DatabaseURL has no fallback: a process that cannot reach the database would
	// accept commands, execute nothing, and report success.
	DatabaseURL string
	MaxConns    int

	TopicOrders  string
	TopicAccount string
	TopicQuotes  string
	TopicTrades  string

	// GroupOrders and GroupAccount are shared subscription names: partition
	// ownership splits command topics across instances.
	GroupOrders  string
	GroupAccount string
	// GroupQuotes is per-instance so every instance receives every quote
	// message. See docs/adr/fxts_trading/0004.
	GroupQuotes string

	// BatchMaxMsgs and BatchMaxAge are the two flush triggers for a partition
	// worker. The age is the deliberate latency cost of batching.
	BatchMaxMsgs int
	BatchMaxAge  time.Duration

	// QueueMaxMsgs bounds the command work waiting between the broker and a
	// partition worker, in messages: it sizes the consumer's queue of Jobs at
	// QueueMaxMsgs/BatchMaxMsgs. Full means the broker stops polling, which shows
	// up as consumer lag rather than as memory.
	QueueMaxMsgs int
	// QuoteQueueMax is the quote consumer's per-poll cap and the same bound in
	// Jobs on its waiting queue. Nothing is dropped from it: a batch is applied
	// into the price cache and acknowledged, and a price that is not newer than
	// the one held is discarded there, last-wins.
	QuoteQueueMax int

	// QuoteMaxAge rejects trading against a price we have not seen update.
	QuoteMaxAge time.Duration
	// CmdMaxAge rejects a command whose sender saw a different market.
	CmdMaxAge time.Duration
	// CmdMaxSkew rejects envelopes stamped in the future. Either of the two may be
	// 0, which turns that guard off.
	CmdMaxSkew time.Duration

	// TxTimeout bounds one batch transaction: a lock wait must not hold a
	// partition hostage.
	TxTimeout time.Duration
	// RetryAttempts is how many times an infrastructure failure is retried
	// before the item is reported as INTERNAL. The budget is this service's, which
	// is why it is not in the shared module (docs/adr/fxts_common/0008).
	RetryAttempts int

	// InstanceID identifies this process, which is what makes the quote
	// subscription per-instance.
	InstanceID string
)

// Load reads the environment for a process that consumes and publishes: tradingd.
// The broker kind and its endpoint have no fallback — guessing either means a
// service that looks healthy while watching nothing.
func Load() error { return load(false) }

// LoadWithoutMQ reads it for a process that only writes to the database, such as
// loadgen. A tool that takes MQ_KIND and cannot use it is a tool that fails on a
// misconfiguration it cannot cause. A MQ_KIND that is present and wrong is still an
// error, because that environment is a mistake either way.
func LoadWithoutMQ() error { return load(true) }

func load(noMQ bool) error {
	opts := []config.PlatformOption{config.WithDebugPort("8081")} // this service's own operational port
	if noMQ {
		opts = append(opts, config.WithoutMQ())
	}

	p, err := config.LoadPlatform("trading", opts...)
	if err != nil {
		return err
	}
	Platform = p
	InstanceID = env.InstanceID()

	// DATABASE_URL is this service's own setting, and it has no fallback: every
	// write trading makes goes to that database, and a guessed one is a process that
	// reports success while writing somewhere nobody reads.
	dsn, err := env.Required("DATABASE_URL")
	if err != nil {
		return err
	}
	DatabaseURL = dsn

	maxConns, err := env.Int("DB_MAX_CONNS", 16)
	if err != nil {
		return err
	}
	MaxConns = maxConns

	TopicOrders = env.String("TOPIC_ORDERS", wire.TopicOrders)
	TopicAccount = env.String("TOPIC_ACCOUNTS", wire.TopicAccounts)
	TopicQuotes = env.String("TOPIC_QUOTES", wire.TopicQuotes)
	TopicTrades = env.String("TOPIC_TRADES", wire.TopicTrades)

	GroupOrders = env.String("GROUP_ORDERS", "fxts-trading-orders")
	GroupAccount = env.String("GROUP_ACCOUNTS", "fxts-trading-accounts")
	GroupQuotes = env.String("GROUP_QUOTES", "fxts-trading-quotes-"+InstanceID)
	if profile := p.Experiment; profile != nil {
		GroupQuotes = profile.Group("trading", "quotes", InstanceID)
		GroupOrders = profile.Group("trading", "orders", "")
		GroupAccount = profile.Group("trading", "accounts", "")
	}

	batchMsgs, err := env.Int("BATCH_MAX_MSGS", 100)
	if err != nil {
		return err
	}
	BatchMaxMsgs = batchMsgs

	batchAge, err := env.NonNegativeDuration("BATCH_MAX_AGE", 5*time.Millisecond)
	if err != nil {
		return err
	}
	BatchMaxAge = batchAge

	queueMax, err := env.Int("QUEUE_MAX_MSGS", 1000)
	if err != nil {
		return err
	}
	QueueMaxMsgs = queueMax

	quoteQueueMax, err := env.Int("QUOTE_QUEUE_MAX", 512)
	if err != nil {
		return err
	}
	QuoteQueueMax = quoteQueueMax

	quoteMaxAge, err := env.NonNegativeDuration("QUOTE_MAX_AGE", time.Second)
	if err != nil {
		return err
	}
	QuoteMaxAge = quoteMaxAge

	cmdMaxAge, err := env.NonNegativeDuration("CMD_MAX_AGE", 30*time.Second)
	if err != nil {
		return err
	}
	CmdMaxAge = cmdMaxAge

	cmdMaxSkew, err := env.NonNegativeDuration("CMD_MAX_SKEW", 5*time.Second)
	if err != nil {
		return err
	}
	CmdMaxSkew = cmdMaxSkew

	txTimeout, err := env.NonNegativeDuration("TX_TIMEOUT", 5*time.Second)
	if err != nil {
		return err
	}
	TxTimeout = txTimeout

	retries, err := env.Int("RETRY_ATTEMPTS", 3)
	if err != nil {
		return err
	}
	RetryAttempts = retries

	return nil
}
