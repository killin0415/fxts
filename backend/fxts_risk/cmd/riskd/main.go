// Command riskd is the risk engine: it holds the account view in memory, prices
// open positions from fx.quotes, and publishes FORCE_CLOSE to fx.orders for
// accounts at or below the stop-out level.
//
// Startup is a gate (docs/adr/fxts_risk/0005). The broker must be reachable, the
// three topics must already exist, the database must answer, the role must have its
// grants, and the first snapshot must read. Each of those is a thing this process
// cannot do without, so failing one exits with a message an operator can act on
// rather than starting a process that looks healthy while watching nothing. The size
// of the book is not one of them: an empty book is a state of trading's database, so
// it warns and starts (docs/adr/fxts_risk/0011). What changed since that decision is
// that there is also a readiness signal: /readyz answers once the gate has been
// passed and this process is watching the book (docs/adr/fxts_risk/0008), which
// reports the fact the gate enforces rather than weakening it.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	runtimedebug "runtime/debug" // aliased: debug is fxts_common's operational package
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/broker/kafka"
	"github.com/kurotail/fxts/backend/fxts_common/broker/pulsar"
	"github.com/kurotail/fxts/backend/fxts_common/debug"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/quote"

	"fxts_risk/internal/config"
	"fxts_risk/internal/metrics"
	"fxts_risk/internal/repo"
	"fxts_risk/internal/risk"
	"fxts_risk/internal/state"
)

// views are the read contract this service is granted: trading's two gateway
// views, and nothing else. See backend/fxts_trading/scripts/readonly-role.sql.
var views = []string{"gateway_accounts", "gateway_orders"}

// tradeQueueMax bounds the inbound event queue. A dropped event is a balance that
// never moved, so that path blocks rather than drops, and the transport's own
// bound is set to the same number so the pressure lands on the broker — as Kafka
// poll backpressure, as Pulsar receiver-queue flow control — rather than in memory.
const tradeQueueMax = 256

// pingTries and pingWait cover a database container still coming up. Three tries
// five seconds apart is long enough for Postgres' own first-start sequence and
// short enough that an operator notices a wrong URL inside fifteen seconds.
const (
	pingTries = 3
	pingWait  = 5 * time.Second
)

// consumers are this instance's two subscriptions: fx.quotes in its own name so
// every price is seen, fx.trades in the shared one so close deltas are read once.
type consumers struct {
	quotes broker.Consumer
	trades broker.Consumer
}

func (c *consumers) close() error {
	// Both are closed even when the first reports: a consumer that will not close
	// cleanly is still a consumer this process is done with.
	return errors.Join(c.quotes.Close(), c.trades.Close())
}

// lag sums both consumers' numbers under their topic names. The quote path has one
// consumer and the event path one, so a topic never appears twice; the merge is
// here so the metric does not care which transport produced the numbers.
func (c *consumers) lag() map[string]int64 {
	out := make(map[string]int64)
	for topic, lag := range c.quotes.Lag() {
		out[topic] += lag
	}
	for topic, lag := range c.trades.Lag() {
		out[topic] += lag
	}
	return out
}

// brokerGate refuses to start without a broker that answers and three topics that
// already exist (docs/adr/fxts_risk/0005). Each transport asks in its own way, and neither
// conjures a topic nobody created. What it returns is the set the producers and
// consumers are built with, so nothing in this process can touch a name that was
// not checked here.
func brokerGate(ctx context.Context, topics []string) (*broker.Topics, error) {
	switch {
	case config.Platform.IsKafka():
		return kafka.GateProfile(ctx, config.Platform.KafkaBrokers, topics, config.Platform.Experiment)
	case config.Platform.IsPulsar():
		return pulsar.GateProfile(ctx, config.Platform.PulsarAdminURL, topics, config.Platform.Experiment)
	}
	return nil, fmt.Errorf("riskd: unsupported MQ_KIND %q", config.Platform.BrokerKind)
}

// newProducer connects the broker this process publishes FORCE_CLOSE to. It can
// publish only to what the gate verified.
func newProducer(verified *broker.Topics) (broker.Producer, error) {
	switch {
	case config.Platform.IsKafka():
		p, err := kafka.NewProducer(config.Platform.KafkaBrokers, verified)
		if err != nil {
			return nil, fmt.Errorf("riskd: producer: %w", err)
		}
		return p, nil
	case config.Platform.IsPulsar():
		p, err := pulsar.NewProducer(config.Platform.PulsarURL, verified)
		if err != nil {
			return nil, fmt.Errorf("riskd: producer: %w", err)
		}
		return p, nil
	}
	return nil, fmt.Errorf("riskd: unsupported MQ_KIND %q", config.Platform.BrokerKind)
}

// newConsumers builds the two subscriptions for the transport MQ_KIND names. The
// two kinds differ in shape — a Kafka group of partitions versus a Pulsar
// subscription of keys — and agree on the two facts that matter here: fx.quotes is
// read whole by this instance, and fx.trades is read once. Both subscribe only
// what the gate verified.
func newConsumers(engine *risk.Engine, verified *broker.Topics) (*consumers, error) {
	switch {
	case config.Platform.IsKafka():
		quotes, err := kafka.NewConsumer(kafka.ConsumerOptions{
			Brokers:  config.Platform.KafkaBrokers,
			Group:    config.GroupQuotes,
			Topics:   []string{config.TopicQuotes},
			Verified: verified,
			// Prices are absolute and last-wins makes a replay harmless, so reading
			// the topic from the start means the first pass has prices rather than an
			// empty cache and a book full of Unpriced accounts.
			FromEarliest: true,
		})
		if err != nil {
			return nil, fmt.Errorf("riskd: quote consumer: %w", err)
		}
		trades, err := kafka.NewConsumer(kafka.ConsumerOptions{
			Brokers:  config.Platform.KafkaBrokers,
			Group:    config.GroupTrades,
			Topics:   []string{config.TopicTrades},
			Verified: verified,
			// A replay of close deltas would credit the same balance twice against a
			// snapshot that already contains those closes, so this group starts at the
			// committed offset, or at the end when it has none.
			FromEarliest: false,
			// Losing a partition must not lose the accounts that came through it: the
			// state comes from the snapshot plus events, not from partition ownership.
			OnRevoked: func(_ []string) { engine.TriggerReconcile() },
		})
		if err != nil {
			_ = quotes.Close()
			return nil, fmt.Errorf("riskd: trade consumer: %w", err)
		}
		return &consumers{quotes: quotes, trades: trades}, nil

	case config.Platform.IsPulsar():
		quotes, err := pulsar.NewConsumer(pulsar.ConsumerOptions{
			URL:      config.Platform.PulsarURL,
			AdminURL: config.Platform.PulsarAdminURL,
			Topic:    config.TopicQuotes,
			Verified: verified,
			// A subscription name only this instance uses is how broadcast works on
			// Pulsar: the Go client has no Broadcast type, so every instance needs its
			// own cursor over the whole topic.
			Subscription: config.GroupQuotes,
			FromEarliest: true,
			ReceiverSize: config.QuoteQueueMax,
		})
		if err != nil {
			return nil, fmt.Errorf("riskd: quote consumer: %w", err)
		}
		trades, err := pulsar.NewConsumer(pulsar.ConsumerOptions{
			URL:          config.Platform.PulsarURL,
			AdminURL:     config.Platform.PulsarAdminURL,
			Topic:        config.TopicTrades,
			Verified:     verified,
			Subscription: config.GroupTrades,
			// Key_Shared routes an account's events to one consumer, which is what
			// keeps one account's deltas in the order trading wrote them.
			KeyShared:    true,
			ReceiverSize: tradeQueueMax,
			// A gap in what this instance heard is reconciled now rather than at the
			// next tick — the same reason Kafka reconciles on a revocation.
			OnDisconnected: engine.TriggerReconcile,
		})
		if err != nil {
			_ = quotes.Close()
			return nil, fmt.Errorf("riskd: trade consumer: %w", err)
		}
		return &consumers{quotes: quotes, trades: trades}, nil
	}
	return nil, fmt.Errorf("riskd: unsupported MQ_KIND %q", config.Platform.BrokerKind)
}

func main() {
	if err := run(); err != nil {
		logger.L.Error("riskd exiting", "err", err)
		os.Exit(1)
	}
}

func run() error {
	if err := config.Load(); err != nil {
		return err
	}
	logBuildInfo()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	topics := []string{config.TopicOrders, config.TopicQuotes, config.TopicTrades}
	verified, err := brokerGate(ctx, topics)
	if err != nil {
		return err
	}

	db, err := repo.Open(ctx, config.DatabaseURL, config.MaxConns)
	if err != nil {
		return err
	}
	defer db.Close()

	if err := pingDatabase(ctx, db); err != nil {
		return err
	}
	if err := db.CheckViews(ctx, views); err != nil {
		return err
	}

	prod, err := newProducer(verified)
	if err != nil {
		return err
	}
	defer prod.Close()

	view := state.New()
	cache := quote.NewCache()

	// The first snapshot is the starting point of the view, so a read that fails is
	// fatal: a service that started with no view would decide nothing at all while
	// its /metrics looked fine and its /healthz answered ok. A read that succeeds and
	// returns nothing is a different thing. An empty book means trading has made the
	// views and no account exists yet, which warns and starts because a restart is
	// not what creates an account (docs/adr/fxts_risk/0011).
	snap, err := db.Snapshot(ctx)
	if err != nil {
		return fmt.Errorf("riskd: first snapshot: %w", err)
	}
	drift := view.Replace(snap)
	if len(drift) > 0 {
		metrics.StateDrift.Add(float64(len(drift)))
		logger.L.Warn("quota does not match balance minus used margin at startup",
			"accounts", len(drift))
	}
	if view.Count() == 0 {
		logger.L.Warn("starting with an empty book: gateway_accounts has no rows, so no account exists",
			"open_positions", len(snap.Orders),
			"likely_cause", "nothing provisioned yet (backend/fxts_gateway/cmd/accountctl), or every account is deleted")
	}
	logger.L.Info("starting with the whole book",
		"accounts", view.Count(), "open_positions", len(snap.Orders),
		"stopout_level", config.StopoutLevel.StringFixed(2),
		"quote_max_age", config.QuoteMaxAge, "sync_interval", config.SyncInterval,
		"instance_id", config.InstanceID)

	engine := risk.New(risk.Config{
		StopoutLevel:     config.StopoutLevel,
		QuoteMaxAge:      config.QuoteMaxAge,
		SyncInterval:     config.SyncInterval,
		CloseMaxAttempts: config.CloseMaxAttempts,
		ClosePendingTTL:  config.ClosePendingTTL,
		QuoteQueueMax:    config.QuoteQueueMax,
		TradeQueueMax:    tradeQueueMax,
		TopicOrders:      config.TopicOrders,
	}, view, cache, prod, db)

	cons, err := newConsumers(engine, verified)
	if err != nil {
		return err
	}
	defer cons.close()

	engine.SetLag(cons.lag)

	// A shutdown stops emitting closes before it stops the loop: a SIGTERM must
	// not leave a process liquidating accounts on its way out.
	context.AfterFunc(ctx, engine.StopQueued)

	srv := debug.New(config.Platform.Host, config.Platform.DebugPort, metrics.Registry)
	go debug.Observe(ctx, metricsInterval, func() { engine.ObserveMetrics(engine.Now()) })

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return srv.Serve(gctx, 3*time.Second) })
	g.Go(func() error { return engine.Run(gctx) })
	g.Go(func() error { return cons.quotes.Start(gctx, engine.QuoteHandler) })
	g.Go(func() error { return cons.trades.Start(gctx, engine.TradeHandler) })

	// Ready is set once everything this process needs is running: the gate has
	// verified the topics, the view holds the first snapshot, and the consumers and
	// the loop have been started. /healthz answers for a process that is running;
	// this says the process is watching the book (docs/adr/fxts_risk/0008).
	debug.SetReady(true)

	err = g.Wait()
	if errors.Is(err, context.Canceled) {
		// A signal is an expected ending. Anything else is a consumer or the
		// debug server giving up, which the caller reports and exits non-zero on.
		logger.L.Info("riskd stopped", "closes_pending", view.PendingCount())
		return nil
	}
	return err
}

// metricsInterval is how often the gauges that nothing else reports are refreshed:
// queue depth, pending closes, consumer lag. The pass itself sets what a pass
// knows; this is what keeps those numbers moving when no pass is happening.
const metricsInterval = 5 * time.Second

// pingDatabase retries the first ping so a database container still coming up is a
// wait rather than a crash. It gives up with the last error, which names the URL's
// host as much as pgx does.
func pingDatabase(ctx context.Context, db *repo.DB) error {
	var err error
	for attempt := 1; attempt <= pingTries; attempt++ {
		err = db.Ping(ctx)
		if err == nil {
			return nil
		}
		logger.L.Warn("trading database not answering",
			"attempt", attempt, "tries", pingTries, "wait", pingWait, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pingWait):
		}
	}
	return err
}

// logBuildInfo records what this process is, once. A wrong image tag is otherwise
// invisible: every log line looks the same whichever build produced it, and a
// decision that stopped out the book on the wrong threshold looks like a market
// event rather than a deploy.
func logBuildInfo() {
	info, ok := runtimedebug.ReadBuildInfo()
	if !ok {
		logger.L.Info("riskd starting", "build", "unknown")
		return
	}
	logger.L.Info("riskd starting", buildInfoFields(info)...)
}

// buildInfoFields is the part that decides what is worth saying about a build:
// which program, which toolchain, which commit, and whether that commit was the
// tree it was built from. Everything else in the build info — every transitive
// dependency — belongs in `go version -m <binary>`, not in a log line read by
// someone debugging a liquidation at three in the morning.
func buildInfoFields(info *runtimedebug.BuildInfo) []any {
	fields := []any{"module", info.Path, "go_version", info.GoVersion}
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			fields = append(fields, "revision", s.Value)
		case "vcs.modified":
			// A revision alone cannot be reproduced: whether the working tree was
			// dirty decides whether the binary is the commit it names.
			fields = append(fields, "vcs_modified", s.Value)
		}
	}
	// "(devel)" is what a build from a working tree reports, which the revision
	// already says. Naming a version nobody tagged is worse than naming nothing.
	if info.Main.Version != "" && info.Main.Version != "(devel)" {
		fields = append(fields, "version", info.Main.Version)
	}
	return fields
}
