// Command server runs the fxts_gateway HTTP API: the account and order endpoints,
// and the two live streams that carry fxts_trading's messages to a caller's socket.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/debug"
	"github.com/kurotail/fxts/backend/fxts_common/logger"

	"fxts_gateway/internal/config"
	"fxts_gateway/internal/handler"
	"fxts_gateway/internal/httplog"
	"fxts_gateway/internal/metrics"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/mq"
	"fxts_gateway/internal/repo"
	"fxts_gateway/internal/service"
	"fxts_gateway/internal/stream"
)

// shutdownTimeout bounds how long in-flight requests may finish after SIGINT or
// SIGTERM, which is how podman stops the container.
const shutdownTimeout = 10 * time.Second

// metricsInterval is how often the gauges nothing else reports are refreshed: open
// streams, the market buffer, consumer lag, the two pools. The counters move when
// the thing they count happens; these only move when someone looks.
const metricsInterval = 5 * time.Second

func main() {
	if err := run(); err != nil {
		logger.L.Error(err.Error())
		os.Exit(1)
	}
}

func run() error {
	if err := config.Load(); err != nil {
		return err
	}
	// This process publishes, so the broker settings are checked before it can
	// answer anything. Starting without them would mean serving a GET /orders that
	// works and a POST /orders that fails on every request.
	if err := config.RequireMQ(); err != nil {
		return err
	}
	// The group names are checked before anything connects: a gateway pointed at a
	// name in fxts_trading's namespace would be consuming that service's own
	// messages, and every stream would be silently partial.
	tradesGroup, err := config.TradesGroup()
	if err != nil {
		return err
	}
	quotesGroup, err := config.QuotesGroup()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := repo.Open(ctx, config.DatabaseURL, config.MaxConns)
	if err != nil {
		return err
	}
	defer db.Close()

	if err := db.ApplySchema(ctx); err != nil {
		return err
	}

	// The second pool is fxts_trading's database, read through its published
	// views. Checking the views here is what turns "nobody ran trading's schema"
	// into a startup message instead of a user's 500.
	trading, err := repo.OpenTrading(ctx, config.TradingDatabaseURL, config.TradingDBMaxConns)
	if err != nil {
		return err
	}
	defer trading.Close()

	if err := trading.RequireViews(ctx); err != nil {
		return err
	}

	// The gate is the shared startup rule: it asks the broker whether every topic
	// this process will touch exists, and refuses to start when one does not
	// (docs/adr/fxts_common/0003). The three are asked in one pass, because a
	// gateway that started against two of them would answer 101 Switching Protocols
	// and stream nothing on the third — the worst failure a caller can be given.
	topics := []string{config.TopicOrders, config.TopicTrades, config.TopicQuotes}
	verified, err := mq.Gate(ctx, topics)
	if err != nil {
		return err
	}

	producer, err := mq.Producer(verified)
	if err != nil {
		return err
	}
	defer producer.Close()

	users := repo.NewUsers(db)
	tokens := repo.NewTokens(db)
	bindings := repo.NewBindings(db)
	reader := repo.NewGatewayReader(trading)

	if err := seedAdmin(ctx, users, config.AdminUsername, config.AdminPassword); err != nil {
		return err
	}

	authService := service.NewAuth(users, tokens)
	userService := service.NewUsers(users)
	accountService := service.NewAccounts(bindings, reader)
	orderService, err := service.NewOrders(bindings, reader, producer, config.TopicOrders)
	if err != nil {
		return err
	}

	hub := stream.NewHub(stream.Limits{
		MaxConnections:   config.WSMaxConnections,
		MaxTradesPerUser: config.WSTradesMaxPerUser,
		SendQueueMax:     config.WSSendQueueMax,
		QuoteMaxAge:      config.WSQuoteMaxAge,
		QuoteMaxSkew:     config.WSQuoteMaxSkew,
	})

	// The two consumers start before the listener: a stream opened one second after
	// startup should already be seeing the topic, and a broker that cannot be
	// subscribed to is reported as a paused stream rather than as a first connection
	// that got nothing.
	lag := &streamLag{}
	tradesDone := make(chan struct{})
	quotesDone := make(chan struct{})
	go runStream(ctx, hub, lag, model.StreamTrades, hub.Trades,
		func() (broker.Consumer, error) {
			return streamConsumer(verified, config.TopicTrades, tradesGroup)
		}, tradesDone)
	go runStream(ctx, hub, lag, model.StreamQuotes, hub.Quotes,
		func() (broker.Consumer, error) {
			return streamConsumer(verified, config.TopicQuotes, quotesGroup)
		}, quotesDone)

	mux := handler.Routes(
		handler.NewAuthHandler(authService),
		handler.NewUserHandler(userService, authService),
		handler.NewAccountHandler(accountService, authService),
		// The order ceiling belongs to the HTTP layer: an over-limit POST /orders is
		// refused here, before the request reaches the service that would publish it.
		handler.NewOrderHandler(orderService, authService, handler.NewRateLimiter(config.OrderRatePerUserPerSec, nil)),
		handler.NewWSHandler(authService, userService, accountService, hub, config.WSPingInterval),
		// The same buffer the quote stream reads, answered as one body: a page cannot
		// put a token on a socket upgrade, so this is how it sees prices
		// (docs/adr/fxts_gateway/0018).
		handler.NewQuoteHandler(authService, hub),
	)
	logger.L.Info("server: publishing order commands",
		"kind", config.Platform.BrokerKind, "topic", config.TopicOrders)
	logger.L.Info("server: streaming trade events",
		"kind", config.Platform.BrokerKind, "topic", config.TopicTrades, "group", tradesGroup,
		"max_connections", config.WSMaxConnections, "trades_per_user", config.WSTradesMaxPerUser,
		"send_queue", config.WSSendQueueMax, "ping", config.WSPingInterval.String())
	logger.L.Info("server: streaming quote batches",
		"kind", config.Platform.BrokerKind, "topic", config.TopicQuotes, "group", quotesGroup,
		"quote_max_age", config.WSQuoteMaxAge.String(), "quote_max_skew", config.WSQuoteMaxSkew.String())
	logger.L.Info("instance identity", "instance_id", config.InstanceID)

	// The operational server is a port of its own: /healthz, /readyz, /metrics and
	// pprof never sit on the port callers reach, because that port is the one a
	// proxy routes and the one a caller can hit (docs/adr/fxts_gateway/0011).
	operational := debug.New(config.Platform.Host, config.Platform.DebugPort, metrics.Registry)
	go debug.Observe(ctx, metricsInterval, func() {
		now := time.Now()
		hub.ObserveMetrics(now)
		metrics.Lag(lag.lag())
		gatewayInUse, gatewayMax := db.PoolStats()
		metrics.Pool("gateway", gatewayInUse, gatewayMax)
		tradingInUse, tradingMax := trading.PoolStats()
		metrics.Pool("trading", tradingInUse, tradingMax)
	})

	// The sweep runs on the request pool but not on the request path. Joining it
	// below is what stops it from reaching a pool that has already been closed.
	sweepDone := make(chan struct{})
	if config.TokenSweepInterval > 0 {
		go runTokenSweep(ctx, tokens, config.TokenSweepInterval, sweepDone)
		logger.L.Info("server: sweeping expired refresh tokens", "interval", config.TokenSweepInterval)
	} else {
		close(sweepDone)
		logger.L.Warn("server: refresh-token sweep disabled, TOKEN_SWEEP_INTERVAL=0")
	}

	server := &http.Server{
		Addr: net.JoinHostPort(config.Platform.Host, config.Port),
		// ReadHeaderTimeout bounds a slowloris-style request. It does not apply to an
		// upgraded connection — headers are already read by then — so a stream is
		// bounded instead by the pong deadline in internal/handler, which is what
		// ends a socket whose peer vanished without a close frame. ReadTimeout and
		// WriteTimeout stay unwritten: either one would kill a stream that has
		// nothing to say (docs/fxts_gateway/TODO.md).
		ReadHeaderTimeout: 10 * time.Second,
		Handler:           httplog.Wrap(handler.JSONErrors(mux)),
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe()
	}()

	operationalErr := make(chan error, 1)
	go func() {
		operationalErr <- operational.Serve(ctx, 3*time.Second)
	}()

	logger.L.Info("server: listening", "addr", server.Addr)
	logger.L.Info("server: serving the operational endpoints", "addr", operational.Addr())

	// Ready is said once everything a stream needs exists: both databases answered,
	// the gate confirmed the topics, the consumers have been started, and the API is
	// listening. /healthz answers for a process that is running; this is the process
	// saying it can hold a socket open and answer it (docs/adr/fxts_gateway/0011).
	debug.SetReady(true)

	var serveResult error
	select {
	case err := <-serveErr:
		serveResult = err
		stop() // cancel ctx so the sweep, the streams and the operational port end
	case err := <-operationalErr:
		// The operational port is not the API, but a process whose operator cannot
		// read it is a process nobody can debug: treat it as a failure and leave.
		serveResult = err
		stop()
	case <-ctx.Done():
		logger.L.Info("server: shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		// Ready is withdrawn first: an orchestrator that rolls this process while it
		// is draining should stop sending work to it, and a stream that is about to
		// be ended is not ready.
		debug.SetReady(false)
		// The streams end first, inside the same window. An upgraded connection is
		// only finished when its handler returns, and server.Shutdown waits for
		// exactly that — so ending the hub here is what turns SIGTERM into a close
		// frame each caller can read, rather than a socket that vanishes mid-frame.
		// It also refuses a new upgrade, which is the right answer while leaving.
		if err := hub.Shutdown(shutdownCtx); err != nil {
			serveResult = err
		}
		if err := server.Shutdown(shutdownCtx); err != nil && serveResult == nil {
			serveResult = err
		}
	}

	<-sweepDone
	<-tradesDone
	<-quotesDone
	if errors.Is(serveResult, http.ErrServerClosed) {
		return nil
	}
	return serveResult
}

// streamConsumer builds one stream's consumer. Both streams are read per instance —
// a Kafka group named for this instance, and a Pulsar subscription named for it —
// because a stream that received a share of the topic would look healthy and be
// wrong (docs/adr/fxts_gateway/0007), and neither is Key_Shared for the same reason: routing one
// account's events to one instance would leave the other instances' sockets silent.
//
// Neither starts from the beginning of its topic. A gateway that replayed a whole
// quote topic at startup would buffer prices every freshness rule then refuses, and
// a trade stream that replayed history would resend events the caller has already
// read. A new group therefore starts where the topic is now, which is what it used
// to do before the seam was shared.
func streamConsumer(verified *broker.Topics, topic, group string) (broker.Consumer, error) {
	return mq.Consumer(mq.ConsumerOptions{
		Topic:    topic,
		Group:    group,
		Verified: verified,
		// Pulsar holds this many messages before the broker stops dispatching, so a
		// socket that has stopped reading pushes the backlog onto the broker rather
		// than into this process — the same ceiling the per-connection queue uses.
		ReceiverSize: config.WSSendQueueMax,
	})
}

// streamLag remembers the consumer each stream is reading through, so the
// operational loop can ask for lag while a stream is between consumers. Between two
// attempts there is no consumer to ask, and the last number reported is what stays
// on /metrics rather than a zero that reads as a caught-up topic.
type streamLag struct {
	mu        sync.Mutex
	consumers map[string]broker.Consumer
}

func (l *streamLag) set(name string, c broker.Consumer) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.consumers == nil {
		l.consumers = map[string]broker.Consumer{}
	}
	l.consumers[name] = c
}

func (l *streamLag) clear(name string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.consumers, name)
}

// lag merges what each live consumer reports, keyed by topic.
func (l *streamLag) lag() map[string]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := map[string]int64{}
	for _, c := range l.consumers {
		for topic, n := range c.Lag() {
			out[topic] = n
		}
	}
	return out
}

// seedAdmin checks the ADMIN_* pair with the same rules the API refuses a malformed
// username or password with (see internal/handler/validate.go), so the pair an
// operator puts in the environment is held to what a user would be refused for.
//
// The count comes first on purpose: the pair only has to be usable when there is an
// admin to create, so an environment that already has one stays a no-op whatever its
// variables say, rather than a failed deploy over a value that is never used.
// service.SeedAdmin counts again to decide what it does with — one startup query for
// a rule that belongs at the edge rather than inside the service.
func seedAdmin(ctx context.Context, users *repo.Users, username, password string) error {
	if username != "" && password != "" {
		count, err := users.CountAdmins(ctx)
		if err != nil {
			return err
		}
		if count == 0 {
			normalized, err := handler.ValidateAdminSeed(username, password)
			if err != nil {
				return fmt.Errorf("server: ADMIN_USERNAME/ADMIN_PASSWORD: %w", err)
			}
			username = normalized
		}
	}
	return service.SeedAdmin(ctx, users, username, password)
}
