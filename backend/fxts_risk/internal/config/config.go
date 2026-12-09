// Package config loads risk's process configuration from the environment.
//
// The platform settings — broker kind and endpoints, the operational address, this
// instance's identity — are fxts_common's config.Platform, so all three services
// read the same variables by the same rules and a value one service accepts cannot
// mean something else in another (docs/adr/fxts_common/0006). What stays here is
// what belongs to this service alone: the level that decides a stop-out, how often
// the view is reconciled, and the ceilings on a close this process has asked for.
// No other service holds a book or waits for a close.
package config

import (
	"fmt"
	"time"

	"github.com/shopspring/decimal"

	"github.com/kurotail/fxts/backend/fxts_common/config"
	"github.com/kurotail/fxts/backend/fxts_common/env"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// defaultStopout is the level a deploy that says nothing gets: half the initial
// margin. It is a decimal literal rather than a float constant because this is the
// number a liquidation is compared against, and the comparison should not depend on
// binary rounding.
var (
	defaultStopout = wire.Money(decimal.RequireFromString("0.5"))
	one            = wire.Money(decimal.NewFromInt(1))
)

var (
	// Platform is the shared settings: the broker kind and endpoints, the
	// operational address, the instance id. main reads it, and hands the topic
	// names to the broker gate before it connects anything.
	Platform config.Platform

	// DatabaseURL is trading's Postgres. The env name says whose database it is
	// because a risk engine that guesses where its balances come from looks
	// healthy while deciding nothing at all: gateway_accounts and gateway_orders
	// are trading's views, and the gateway's own database is never opened.
	DatabaseURL string
	MaxConns    int

	TopicOrders string
	TopicQuotes string
	TopicTrades string

	// GroupTrades is shared: partition ownership splits fx.trades across
	// instances on Kafka, and a shared subscription name does the same on Pulsar.
	// Only one instance is meant to run (docs/adr/fxts_risk/0004).
	GroupTrades string
	// GroupQuotes is per-instance so this process receives every quote batch.
	// A shared group would hand each instance a fraction of the prices.
	GroupQuotes string

	// StopoutLevel is the Margin Level at or below which positions are closed.
	// One threshold, and no margin-call warning: see GLOSSARY.md.
	StopoutLevel wire.Money

	// SyncInterval is how often the in-memory view is reconciled against the
	// database. It is also the window a gap in fx.trades is repaired within.
	SyncInterval time.Duration

	// QuoteMaxAge is how old a held quote may be and still price a position.
	// Beyond it the account is Unpriced, which is undecided rather than safe. Zero
	// turns the rule off, which is what a test that wants every held quote usable
	// asks for.
	QuoteMaxAge time.Duration

	// QuoteQueueMax is the inbound quote ring's capacity. It is drop-oldest: a
	// superseded batch is worth nothing, so the quote path must never block.
	QuoteQueueMax int

	// CloseMaxAttempts bounds one close_id's publishes. A refusal classified
	// retriable consumes an attempt; exhausting it releases the order to be
	// re-decided with a fresh close_id.
	CloseMaxAttempts int
	// ClosePendingTTL is how long an unanswered close_id stays claimed before the
	// position can be decided again.
	ClosePendingTTL time.Duration

	// InstanceID identifies this process, which is what makes the quote
	// subscription per-instance.
	InstanceID string
)

// Load reads the environment for the risk engine. The broker kind and its endpoint
// have no fallback, and neither does the database URL: a process that cannot say
// where its prices and its balances come from is a process that decides nothing.
func Load() error {
	// 8083: trading's operational port is 8081 and the gateway's is 8080, so this
	// service is the family's third process with a port. It cannot be 8082 —
	// trading's Pulsar profile maps the broker's admin API to the host's 8082
	// (fxts_trading/compose.yaml), and PULSAR_ADMIN_URL for that stack is
	// `http://localhost:8082`, so a Pulsar-configured riskd would collide with the
	// admin it has to reach. The port a process serves is not the port a transport
	// answers on, and taking the free one means one default works under both broker
	// profiles (docs/adr/fxts_risk/0008). The variable is DEBUG_PORT, which is what the other
	// two services read; this service used to call it PORT.
	p, err := config.LoadPlatform("risk", config.WithDebugPort("8083"))
	if err != nil {
		return err
	}
	Platform = p
	InstanceID = p.InstanceID

	dsn, err := env.Required("TRADING_DATABASE_URL")
	if err != nil {
		return err
	}
	DatabaseURL = dsn

	maxConns, err := env.Int("DB_MAX_CONNS", 8)
	if err != nil {
		return err
	}
	MaxConns = maxConns

	TopicOrders = env.String("TOPIC_ORDERS", wire.TopicOrders)
	TopicQuotes = env.String("TOPIC_QUOTES", wire.TopicQuotes)
	TopicTrades = env.String("TOPIC_TRADES", wire.TopicTrades)
	GroupTrades = env.String("GROUP_TRADES", "fxts-risk-trades")
	GroupQuotes = env.String("GROUP_QUOTES", "fxts-risk-quotes-"+InstanceID)
	if profile := p.Experiment; profile != nil {
		GroupQuotes = profile.Group("risk", "quotes", InstanceID)
		GroupTrades = profile.Group("risk", "trades", "")
	}

	// A typo here is fatal rather than defaulted: STOPOUT_LEVEL=10 would stop out
	// the whole book on the first tick, and a level that decides a liquidation is
	// not a number to read through a float (docs/adr/fxts_common/0005).
	level, err := env.Decimal("STOPOUT_LEVEL", defaultStopout)
	if err != nil {
		return err
	}
	if !level.IsPositive() || level.GreaterThan(one) {
		return fmt.Errorf("config: STOPOUT_LEVEL must be greater than 0 and at most 1, got %s", level)
	}
	StopoutLevel = level

	syncInterval, err := env.Duration("SYNC_INTERVAL", 60*time.Second)
	if err != nil {
		return err
	}
	if syncInterval <= 0 {
		return fmt.Errorf("config: SYNC_INTERVAL must be a positive duration")
	}
	SyncInterval = syncInterval

	quoteMaxAge, err := env.NonNegativeDuration("QUOTE_MAX_AGE", time.Second)
	if err != nil {
		return err
	}
	QuoteMaxAge = quoteMaxAge

	quoteQueueMax, err := env.Int("QUOTE_QUEUE_MAX", 512)
	if err != nil {
		return err
	}
	QuoteQueueMax = quoteQueueMax

	attempts, err := env.Int("CLOSE_MAX_ATTEMPTS", 3)
	if err != nil {
		return err
	}
	CloseMaxAttempts = attempts

	pendingTTL, err := env.Duration("CLOSE_PENDING_TTL", 30*time.Second)
	if err != nil {
		return err
	}
	if pendingTTL <= 0 {
		return fmt.Errorf("config: CLOSE_PENDING_TTL must be a positive duration")
	}
	ClosePendingTTL = pendingTTL

	return nil
}
