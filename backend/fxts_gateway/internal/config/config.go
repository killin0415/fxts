// Package config loads the gateway's process configuration from the environment.
//
// The platform settings — broker kind and endpoints, the operational address, this
// instance's identity — are fxts_common's config.Platform, so all three services
// read the same variables by the same rules and a value one service accepts cannot
// mean something else in another (docs/adr/fxts_common/0006). What stays here is
// what belongs to this service alone: the two signing keys, the two database URLs,
// the ceilings on the live streams, and the rule that this instance's consumer
// group must never be one of fxts_trading's. No other service mints tokens, reads
// two databases, or holds sockets open on behalf of a caller.
//
// The topic names come from the contract's defaults (fxts_common/wire), so a
// deployment that says nothing publishes and streams the names fxts_trading
// consumes from — see docs/adr/fxts_gateway/0010.
package config

import (
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/config"
	"github.com/kurotail/fxts/backend/fxts_common/env"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

const (
	AccessTokenTTL  = 15 * time.Minute
	RefreshTokenTTL = 7 * 24 * time.Hour

	// TokenSweepIntervalDefault is how often expired refresh tokens are purged.
	// One row per user keeps the table small, so five minutes is cleanup, not a
	// pressure valve.
	TokenSweepIntervalDefault = 5 * time.Minute

	// TradingDBMaxConnsDefault is the ceiling on the read-only pool against
	// fxts_trading. Every request against it is one query, and the role
	// fxts_trading grants (backend/fxts_trading/scripts/readonly-role.sql) has its
	// own connection limit of 20, so a bigger pool here would only lose connections
	// faster.
	TradingDBMaxConnsDefault = 5

	// OrderRateDefault is how many order commands one user may publish per
	// second. It is a guard against a runaway client, not a throughput target:
	// trading executes commands as fast as the topic delivers them.
	OrderRateDefault = 5

	// WSMaxConnectionsDefault is the ceiling on open streams in this process.
	// Every one of them is a goroutine pair and a bounded queue, so the cap is
	// memory rather than fairness: a gateway that ran out of memory mid-market
	// stops streaming everything, which is worse than refusing one connection.
	WSMaxConnectionsDefault = 1000

	// WSTradesMaxPerUserDefault is how many trade streams one user may have open
	// at once. A client that needs more than a handful is either a misconfigured
	// proxy loop or someone reading other users' events they do not own, and both
	// are refused rather than tolerated.
	WSTradesMaxPerUserDefault = 4

	// WSSendQueueMaxDefault is how many frames may wait behind a slow connection
	// before the oldest is dropped. It is per connection, so one client that has
	// stopped reading costs this much and nothing more: the consumer never waits
	// for a socket.
	WSSendQueueMaxDefault = 256

	// WSPingIntervalDefault is how often a stream asks whether its peer is still
	// there. A connection whose pong never arrives is closed, which is what keeps
	// a client that vanished without a close frame from holding a stream slot
	// forever. 30s is also below the `proxy_read_timeout` the nginx block in
	// docs/fxts_gateway/PRODUCTION.md sets for /ws/, so a quiet quote stream is not
	// cut off by the proxy.
	WSPingIntervalDefault = 30 * time.Second

	// WSQuoteMaxAgeDefault is how old a quote may be and still be offered as a
	// snapshot when a connection opens. A price older than this is not a market,
	// and showing one as if it were is worse than showing nothing.
	WSQuoteMaxAgeDefault = time.Second

	// WSQuoteMaxSkewDefault is how far ahead of this process a quote batch may be
	// stamped. Beyond it the batch is discarded, as fxts_trading discards it: a
	// producer with a broken clock must not be able to pin a snapshot that never
	// ages out.
	WSQuoteMaxSkewDefault = 5 * time.Second
)

// tradingGroupPrefix is fxts_trading's namespace for its own consumer groups and
// subscriptions. A gateway configured into it would join trading's queues and
// consume messages meant for trading's workers — a deployment that streams a
// fraction of everything while looking healthy.
const tradingGroupPrefix = "fxts-trading-"

// Loaded process configuration. Load populates these before the server starts;
// they stay empty during `go test` unless a test calls Load itself.
var (
	// Platform is the shared settings: the broker kind and its endpoints, the
	// operational address and port, the instance id. main reads it, and hands the
	// topic names to the broker gate before it connects anything.
	Platform config.Platform
	// InstanceID identifies this process, which is what makes a stream group
	// per-instance. It is Platform's, kept here because the group names read it.
	InstanceID string

	JwtKey      []byte
	RefreshKey  []byte
	DatabaseURL string
	// Port is the API's port — the one callers reach. The operational server is
	// Platform.DebugPort, a different port on the same host (docs/adr/fxts_gateway/0011).
	Port     string
	MaxConns int

	AdminUsername string
	AdminPassword string
	// TokenSweepInterval is how often to purge expired refresh tokens; zero
	// means the purge worker does not run at all.
	TokenSweepInterval time.Duration

	// The four topics, named by the contract rather than by this deployment:
	// fxts_trading publishes fx.quotes and fx.trades and consumes fx.orders and
	// fx.accounts, so the defaults are the names that work, and overriding one is
	// a deployment where the two services have agreed to disagree.
	TopicOrders   string
	TopicAccounts string
	TopicTrades   string
	TopicQuotes   string

	// GroupTrades and GroupQuotes name this instance's consumer group on Kafka and
	// its subscription on Pulsar. They default to a name that includes
	// InstanceID, because a shared group would hand each instance a share of a
	// topic and a stream that is silently partial is not a stream (docs/adr/fxts_gateway/0007).
	GroupTrades string
	GroupQuotes string

	// The live-stream limits, all of them per process rather than per request.
	WSMaxConnections   int
	WSTradesMaxPerUser int
	WSSendQueueMax     int
	WSPingInterval     time.Duration
	WSQuoteMaxAge      time.Duration
	WSQuoteMaxSkew     time.Duration

	// TradingDatabaseURL is fxts_trading's database, read through the
	// gateway_* views as a role that cannot write. It is required: GET /accounts
	// and GET /orders have nothing else to answer from.
	TradingDatabaseURL string
	TradingDBMaxConns  int

	// OrderRatePerUserPerSec is the per-user ceiling on POST /orders, enforced by
	// internal/handler before the request reaches the order service.
	OrderRatePerUserPerSec int
)

// Load reads the environment. Signing keys, this service's database URL and
// fxts_trading's database URL have no fallback: a hard-coded secret would let
// anyone mint an access token, and a read pool that points at nothing means every
// account and order read fails.
//
// The broker settings load without MQ_KIND — the account API works with no broker,
// so an entrypoint that only reads can start — but RequireMQ is what any process
// that publishes or streams calls, and it refuses to start instead of answering
// 503 on every order. Naming MQ_KIND is held to the endpoints that kind needs even
// here, because naming a transport is a deploy that meant to use it.
func Load() error {
	// 8084: the API is 8080, fxts_trading's operational port is 8081 and
	// fxts_risk's is 8083, and 8082 is where trading's compose maps Pulsar's admin
	// API — the endpoint PULSAR_ADMIN_URL points at in that stack, so a
	// Pulsar-configured gateway would collide with the admin it has to reach
	// (docs/adr/fxts_gateway/0011).
	p, err := config.LoadPlatform("gateway", config.WithoutMQ(), config.WithDebugPort("8084"))
	if err != nil {
		return err
	}
	Platform = p
	InstanceID = p.InstanceID

	jwtKey, err := keyFromEnv("JWT_KEY")
	if err != nil {
		return err
	}
	refreshKey, err := keyFromEnv("JWT_REFRESH_KEY")
	if err != nil {
		return err
	}
	dsn, err := env.Required("DATABASE_URL")
	if err != nil {
		return err
	}
	maxConns, err := env.Int("DB_MAX_CONNS", 10)
	if err != nil {
		return err
	}
	sweepInterval, err := env.NonNegativeDuration("TOKEN_SWEEP_INTERVAL", TokenSweepIntervalDefault)
	if err != nil {
		return err
	}
	tradingDSN, err := env.Required("TRADING_DATABASE_URL")
	if err != nil {
		return err
	}
	tradingConns, err := env.Int("TRADING_DB_MAX_CONNS", TradingDBMaxConnsDefault)
	if err != nil {
		return err
	}
	orderRate, err := env.Int("ORDER_RATE_PER_USER_PER_SEC", OrderRateDefault)
	if err != nil {
		return err
	}
	maxStreams, err := env.Int("WS_MAX_CONNECTIONS", WSMaxConnectionsDefault)
	if err != nil {
		return err
	}
	tradesPerUser, err := env.Int("WS_TRADES_MAX_PER_USER", WSTradesMaxPerUserDefault)
	if err != nil {
		return err
	}
	sendQueue, err := env.Int("WS_SEND_QUEUE_MAX", WSSendQueueMaxDefault)
	if err != nil {
		return err
	}
	pingInterval, err := positiveDuration("WS_PING_INTERVAL", WSPingIntervalDefault)
	if err != nil {
		return err
	}
	quoteAge, err := positiveDuration("WS_QUOTE_MAX_AGE", WSQuoteMaxAgeDefault)
	if err != nil {
		return err
	}
	quoteSkew, err := positiveDuration("WS_QUOTE_MAX_SKEW", WSQuoteMaxSkewDefault)
	if err != nil {
		return err
	}

	JwtKey = jwtKey
	RefreshKey = refreshKey
	DatabaseURL = dsn
	Port = env.String("PORT", "8080")
	MaxConns = maxConns
	AdminUsername = env.String("ADMIN_USERNAME", "")
	AdminPassword = env.String("ADMIN_PASSWORD", "")
	TokenSweepInterval = sweepInterval
	TradingDatabaseURL = tradingDSN
	TradingDBMaxConns = tradingConns
	OrderRatePerUserPerSec = orderRate
	TopicOrders = env.String("TOPIC_ORDERS", wire.TopicOrders)
	TopicAccounts = env.String("TOPIC_ACCOUNTS", wire.TopicAccounts)
	TopicTrades = env.String("TOPIC_TRADES", wire.TopicTrades)
	TopicQuotes = env.String("TOPIC_QUOTES", wire.TopicQuotes)
	GroupTrades = strings.TrimSpace(env.String("GROUP_TRADES", "fxts-gateway-trades-"+InstanceID))
	GroupQuotes = strings.TrimSpace(env.String("GROUP_QUOTES", "fxts-gateway-quotes-"+InstanceID))
	if profile := p.Experiment; profile != nil {
		GroupQuotes = profile.Group("gateway", "quotes", InstanceID)
		GroupTrades = profile.Group("gateway", "trades", InstanceID)
	}
	WSMaxConnections = maxStreams
	WSTradesMaxPerUser = tradesPerUser
	WSSendQueueMax = sendQueue
	WSPingInterval = pingInterval
	WSQuoteMaxAge = quoteAge
	WSQuoteMaxSkew = quoteSkew
	return nil
}

// RequireMQ checks the settings for a process that publishes or streams. It is the
// shared rule, so it also gates PULSAR_ADMIN_URL: on Pulsar the gate can only ask
// whether the topics exist over the admin API, and a gateway that cannot ask would
// subscribe to names nobody created (docs/adr/fxts_common/0009).
func RequireMQ() error { return Platform.RequireMQ() }

// TradesGroup names this instance's consumer group on Kafka and its subscription
// on Pulsar for the trade topic.
func TradesGroup() (string, error) {
	return streamGroup(GroupTrades, "GROUP_TRADES")
}

// QuotesGroup is TradesGroup for the quote topic. Both are checked the same way,
// because a gateway instance pointed at trading's group name is a misconfiguration
// no request would ever reveal.
func QuotesGroup() (string, error) {
	return streamGroup(GroupQuotes, "GROUP_QUOTES")
}

// streamGroup refuses a name in fxts_trading's namespace. That prefix is trading's
// own queue: joining it means this instance is consuming commands meant for
// trading's workers, and streaming a share of everything to nobody noticing.
func streamGroup(name, env string) (string, error) {
	if name == "" {
		return "", fmt.Errorf("config: %s is not set", env)
	}
	if strings.HasPrefix(name, tradingGroupPrefix) {
		return "", fmt.Errorf("config: %s must not start with %q: that namespace belongs to fxts_trading's "+
			"own consumers, and joining it consumes their messages", env, tradingGroupPrefix)
	}
	return name, nil
}

// keyFromEnv reads a 64-char hex secret and decodes it to 32 raw bytes.
func keyFromEnv(name string) ([]byte, error) {
	v := env.String(name, "")
	if v == "" {
		return nil, fmt.Errorf("config: %s is not set", name)
	}
	if len(v) < 64 {
		return nil, fmt.Errorf("config: %s must be at least 64 hex chars, got %d", name, len(v))
	}
	key, err := hex.DecodeString(v[:64])
	if err != nil {
		return nil, fmt.Errorf("config: %s is not a valid hex string: %w", name, err)
	}
	logger.L.Info("config: " + name + " loaded")
	return key, nil
}

// positiveDuration reads a Go duration that must be greater than zero: env's own
// rule refuses a typo and a negative value, and this service's rule is what refuses
// zero. A stream knob set to zero is a mistake rather than a mode: no ping interval
// means a client that vanished without a close frame keeps its stream slot forever,
// and no freshness window means the snapshot answers stale prices as if they were
// live.
func positiveDuration(name string, fallback time.Duration) (time.Duration, error) {
	d, err := env.Duration(name, fallback)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, fmt.Errorf("config: %s must be positive, got %q", name, env.String(name, ""))
	}
	return d, nil
}
