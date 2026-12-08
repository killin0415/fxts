// Command loadgen measures the round trip the SLO is written against: how long a
// command takes from the moment it is published to fx.orders until its answer
// appears on fx.trades.
//
// It is a client, not a test fixture — it publishes through the same broker seam
// and reads the same topic a real producer does, so what it reports includes queue
// lag, batching latency and the drain path. Run it against a stack and compare p99
// against 50ms at 2 000 commands per second.
//
// Measure a stack that holds nothing else: one service instance, and topics with no
// other run's messages on them. A second instance in the same group consumes half
// the partitions, and a fx.trades still carrying an earlier run's answers delays the
// answers this run is timing — both move the numbers without the service changing.
// The report prints the rate it actually achieved, because a generator that cannot
// publish what it issued has measured its own queue, not the service.
//
// Quotes are generated here too: the service refuses to trade without a live price,
// so a load generator that does not feed one measures refusals, not throughput.
//
// `-quotes-only` runs that price stream by itself, for a stack someone is trading by hand
// rather than measuring. It seeds no accounts and publishes no commands, and it does not
// subscribe to fx.trades: a run with nothing to time would leave a consumer group behind
// for the stack to carry after the generator has stopped.
//
// The replay-plan subcommand is offline: it emits deterministic A1/A2 inputs
// without opening a producer, subscribing to trades or changing the database.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand"
	"os"
	"os/signal"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"uuid"

	"github.com/shopspring/decimal"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/broker/kafka"
	"github.com/kurotail/fxts/backend/fxts_common/broker/pulsar"
	"github.com/kurotail/fxts/backend/fxts_common/config"
	"github.com/kurotail/fxts/backend/fxts_common/env"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "replay-plan" {
		if err := runReplayPlan(os.Args[2:], os.Stdout, os.Stderr); err != nil {
			if err == flag.ErrHelp {
				return
			}
			fail(err)
		}
		return
	}
	var (
		checkProfile = flag.Bool("check-profile", false, "validate the opt-in application profile and account count without connecting")
		rate         = flag.Int("rate", 2000, "commands per second")
		duration     = flag.Duration("duration", 30*time.Second, "how long to generate; 0 with -quotes-only runs the price feed until it is interrupted")
		accounts     = flag.Int("accounts", 1000, "accounts to create and trade across")
		symbols      = flag.Int("symbols", 8, "symbols to quote and trade")
		closeRate    = flag.Float64("close-ratio", 0.5, "fraction of commands that close an order")
		warmup       = flag.Duration("warmup", 2*time.Second, "pause after seeding, before measuring")
		workers      = flag.Int("workers", 4, "publish workers; the requested rate is only achievable if publishing does not block the clock")
		balance      = flag.String("balance", "1000000", "balance every seeded account starts with; small enough to run out turns the run into a measurement of refusals")
		// Ignored alongside it: -rate, -accounts, -balance and -close-ratio belong to
		// the measured run, so a feed needs none of them and none of them is refused.
		quotesOnly = flag.Bool("quotes-only", false, "publish prices only: no accounts seeded, no commands sent, no fx.trades subscription")
	)
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "Usage: loadgen [smoke flags] | loadgen replay-plan -manifest FILE [-limit N] [-intents]")
		flag.PrintDefaults()
	}
	flag.Parse()
	// Go's flag parser stops at the first positional. In particular, never
	// treat a misplaced/misspelled replay subcommand as a default smoke run.
	if flag.NArg() != 0 {
		fail(fmt.Errorf("unexpected argument %q; use loadgen replay-plan -h for an offline plan", flag.Arg(0)))
	}
	if *workers < 1 {
		// One worker is the smallest design that still keeps per-account order.
		*workers = 1
	}
	if *symbols < 1 {
		// A run with no symbol has no price to trade against, and picking one
		// would divide by zero.
		*symbols = 1
	}
	seedBalance, err := decimal.NewFromString(*balance)
	if err != nil {
		fail(fmt.Errorf("--balance must be an exact decimal string, got %q", *balance))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := loadEnv()
	if err != nil {
		fail(err)
	}

	if profile := cfg.platform.Experiment; profile != nil {
		if !*quotesOnly {
			cfg.seedIDs, err = profile.Accounts(*accounts)
			if err != nil {
				fail(err)
			}
		}
		if *checkProfile {
			fmt.Printf("b03-checked profile=%s run=%s broker=%s mode=%s accounts=%d\n", profile.Name, profile.RunID, cfg.platform.BrokerKind, profile.OrderMode, len(cfg.seedIDs))
			return
		}
	} else if *checkProfile {
		fail(fmt.Errorf("-check-profile requires FXTS_EXPERIMENT_PROFILE"))
	}

	if *quotesOnly {
		// Prices, and nothing else. The quote ticker is its own 200 ms loop and does
		// not read -rate, so a stack someone is trading by hand keeps prices inside
		// QUOTE_MAX_AGE whatever rate the flags name, and -duration 0 leaves the feed
		// running until something stops the container.
		producer, _, err := connect(ctx, cfg, false)
		if err != nil {
			fail(err)
		}
		defer producer.Close()

		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		g := newGenerator(producer, newResults(), cfg, 0, *symbols, 0, seedBalance)
		g.startQuotes(cctx)

		until := "until it is stopped"
		if *duration > 0 {
			until = "for " + duration.String()
		}
		fmt.Printf("quoting %d symbols at one batch every 200ms, %s\n", len(g.symbols), until)

		if *duration > 0 {
			select {
			case <-time.After(*duration):
			case <-ctx.Done():
			}
		} else {
			<-ctx.Done()
		}
		fmt.Println("quote stream stopped")
		return
	}

	producer, trades, err := connect(ctx, cfg, true)
	if err != nil {
		fail(err)
	}
	defer producer.Close()
	defer trades.Close()

	// The trades subscription is opened before anything is published, so no answer
	// can be missed.
	results := newResults()
	g := newGenerator(producer, results, cfg, *accounts, *symbols, *closeRate, seedBalance)

	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { _ = trades.Start(cctx, results.handle) }()

	g.startQuotes(cctx)
	if err := g.seed(ctx); err != nil {
		fail(err)
	}
	fmt.Printf("seeded %d accounts at balance %s on %s, trading %d symbols\n",
		*accounts, seedBalance.String(), cfg.platform.BrokerKind, len(g.symbols))
	if len(g.symbols) < *symbols {
		fmt.Printf("  only %d currency pairs exist, so %d symbols were asked for and %d are traded\n",
			len(currencyPairs), *symbols, len(g.symbols))
	}

	g.startProducers(cctx, *workers)

	select {
	case <-time.After(*warmup):
	case <-ctx.Done():
	}

	fmt.Printf("running %.1fs at %d cmd/s with %d publish workers\n", duration.Seconds(), *rate, *workers)
	start := time.Now()
	if err := g.run(ctx, *rate, *duration); err != nil {
		fail(err)
	}
	window := time.Since(start)
	g.stopProducers(ctx)

	// Answers still in flight belong to commands we sent; give them a moment before
	// declaring them lost, otherwise the tail is attributed to the service rather
	// than to the generator stopping.
	select {
	case <-time.After(2 * time.Second):
	case <-ctx.Done():
	}
	results.report(g.timed.Load(), g.sent.Load(), g.unsent.Load(), g.publishErr.Load(), window)
}

type envConfig struct {
	seedIDs  []uuid.UUID
	platform config.Platform
	orders   string
	accounts string
	quotes   string
	trades   string
}

// loadEnv reads the same environment tradingd reads, minus the database: a load
// generator that needed a DSN would be a second thing to configure. The broker is
// still required — this tool publishes, and a run that cannot reach the transport
// measures nothing — so a MQ_KIND that names a kind is checked against the endpoints
// that kind needs, the way tradingd checks them.
func loadEnv() (envConfig, error) {
	p, err := config.LoadPlatform("loadgen", config.WithoutMQ())
	if err != nil {
		return envConfig{}, err
	}
	if !p.HasMQ() {
		return envConfig{}, fmt.Errorf("loadgen: MQ_KIND must be kafka or pulsar")
	}
	return envConfig{
		platform: p,
		orders:   env.String("TOPIC_ORDERS", wire.TopicOrders),
		accounts: env.String("TOPIC_ACCOUNTS", wire.TopicAccounts),
		quotes:   env.String("TOPIC_QUOTES", wire.TopicQuotes),
		trades:   env.String("TOPIC_TRADES", wire.TopicTrades),
	}, nil
}

// gatedTopics are the topics this run touches, which is what the startup gate is given
// (docs/adr/fxts_trading/0017). A price feed publishes fx.quotes and reads nothing, so
// gating it on the two command topics and fx.trades would refuse a stack it is perfectly
// able to feed — the error would name topics the run never opens.
func gatedTopics(c envConfig, readsAnswers bool) []string {
	if !readsAnswers {
		return []string{c.quotes}
	}
	return []string{c.orders, c.accounts, c.quotes, c.trades}
}

// connect gates the topics this run publishes to and reads before it opens
// anything, so a stack whose topics do not exist is an error naming them rather than
// a run that publishes into nowhere and reports every command as lost. It gates the
// topics gatedTopics names for this run's mode.
//
// readsAnswers opens the fx.trades subscription a measured run times its commands
// from. Without it no consumer is built, which is what keeps a price feed from leaving a
// consumer group the stack carries after the feed stops.
func connect(ctx context.Context, c envConfig, readsAnswers bool) (broker.Producer, broker.Consumer, error) {
	group := fmt.Sprintf("fxts-loadgen-%d", rand.Int63())
	if p := c.platform.Experiment; p != nil {
		group = p.Group("loadgen", "trades", c.platform.InstanceID)
	}
	topics := gatedTopics(c, readsAnswers)
	switch {
	case c.platform.IsKafka():
		verified, err := kafka.GateProfile(ctx, c.platform.KafkaBrokers, topics, c.platform.Experiment)
		if err != nil {
			return nil, nil, err
		}
		p, err := kafka.NewProducer(c.platform.KafkaBrokers, verified)
		if err != nil {
			return nil, nil, err
		}
		if !readsAnswers {
			return p, nil, nil
		}
		// Latest, not earliest: the generator wants the answers it is about to
		// cause, not every answer the topic has ever held.
		tc, err := kafka.NewConsumer(kafka.ConsumerOptions{
			Brokers:   c.platform.KafkaBrokers,
			Group:     group,
			Topics:    []string{c.trades},
			Verified:  verified,
			MaxPoll:   500,
			QueueSize: 8,
		})
		if err != nil {
			_ = p.Close()
			return nil, nil, err
		}
		return p, tc, nil
	case c.platform.IsPulsar():
		verified, err := pulsar.GateProfile(ctx, c.platform.PulsarAdminURL, topics, c.platform.Experiment)
		if err != nil {
			return nil, nil, err
		}
		p, err := pulsar.NewProducer(c.platform.PulsarURL, verified)
		if err != nil {
			return nil, nil, err
		}
		if !readsAnswers {
			return p, nil, nil
		}
		tc, err := pulsar.NewConsumer(pulsar.ConsumerOptions{
			URL:          c.platform.PulsarURL,
			AdminURL:     c.platform.PulsarAdminURL,
			Topic:        c.trades,
			Verified:     verified,
			Subscription: group,
			ReceiverSize: 500,
		})
		if err != nil {
			_ = p.Close()
			return nil, nil, err
		}
		return p, tc, nil
	}
	return nil, nil, fmt.Errorf("loadgen: unsupported MQ_KIND %q", c.platform.BrokerKind)
}

type generator struct {
	producer  broker.Producer
	res       *results
	cfg       envConfig
	symbols   []string
	accounts  []account
	closeRate float64
	balance   decimal.Decimal

	openMu sync.Mutex
	open   map[int][]uuid.UUID // account index -> order ids we may still close

	// queues hold commands waiting to be published, one per publish worker. run()
	// hands one a message per tick and never blocks on the broker, because a
	// blocking publish costs a broker round trip and the ticker is the clock: a
	// serial publisher sends whatever rate the broker allows and reports the rate
	// it intended.
	//
	// Sharding by account, rather than one queue for every worker, is what keeps
	// the workload legal. A close names an order this generator placed, so the
	// close must be published after the place; two workers publishing one
	// account's messages would put a close on the partition before its order
	// exists, and the service would correctly answer ORDER_NOT_OPEN. Each account
	// belongs to exactly one worker, so its commands leave in the order issued.
	queues []chan command

	sent       atomic.Int64 // publishes the broker accepted, seed included
	timed      atomic.Int64 // publishes inside the measured window
	unsent     atomic.Int64 // dropped because the queue was full
	publishErr atomic.Int64 // publishes the broker refused

	wg   *sync.WaitGroup
	quit chan struct{}

	rnd *rand.Rand
}

// shardOf picks a publish worker for an account. Any stable hash would do; what
// matters is only that one account always reaches the same worker.
func shardOf(id uuid.UUID) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(id[:])
	return h.Sum64()
}

// command is a message waiting to be published, with the id its answer will carry
// so a failed publish can stop counting it as unanswered.
type command struct {
	msg broker.Message
	id  uuid.UUID
}

type account struct {
	userID, id uuid.UUID
}

// publishQueue bounds one worker's backlog, so a stalled broker shows up as a full
// queue rather than as unbounded memory. Overflow is reported, not absorbed: a
// generator that cannot publish what it issued has measured its own queue, and the
// report must say so rather than blame the service for a shortfall it caused.
const (
	publishQueue = 2048
	publishBatch = 64
)

// startProducers starts one publish worker per shard. A worker takes what is
// already queued — up to publishBatch — rather than waiting for a batch to fill,
// which would add publishBatch/rate seconds to a run at a low rate.
func (g *generator) startProducers(ctx context.Context, workers int) {
	g.wg = &sync.WaitGroup{}
	g.quit = make(chan struct{})
	g.queues = make([]chan command, workers)
	for i := range g.queues {
		g.queues[i] = make(chan command, publishQueue)
	}
	g.wg.Add(workers)
	for i := range g.queues {
		q := g.queues[i]
		go func() {
			defer g.wg.Done()
			batch := make([]command, 0, publishBatch)
			for {
				select {
				case <-g.quit:
					for {
						// Quit means the run is over: publish what is left, in
						// order, so a command issued before the deadline is still
						// counted and timed.
						select {
						case c := <-q:
							batch = append(batch, c)
						default:
							if len(batch) > 0 {
								g.publish(ctx, batch)
							}
							return
						}
					}
				case c := <-q:
					batch = append(batch, c)
				}
				// Take whatever else is already waiting. The label is not decoration:
				// a bare break inside a select breaks the select, which would spin
				// here forever whenever the queue holds fewer than publishBatch.
			fill:
				for len(batch) < publishBatch {
					select {
					case c := <-q:
						batch = append(batch, c)
					default:
						break fill
					}
				}
				g.publish(ctx, batch)
				batch = batch[:0]
			}
		}()
	}
}

// stopProducers tells the workers to drain their shards and waits for the last
// publish to return.
func (g *generator) stopProducers(ctx context.Context) {
	close(g.quit)
	g.wg.Wait()
}

func (g *generator) publish(ctx context.Context, batch []command) {
	msgs := make([]broker.Message, 0, len(batch))
	for _, c := range batch {
		msgs = append(msgs, c.msg)
	}
	if err := g.producer.Produce(ctx, msgs); err != nil {
		g.publishErr.Add(int64(len(batch)))
		for _, c := range batch {
			g.res.forget(c.id)
		}
		return
	}
	g.sent.Add(int64(len(batch)))
	g.timed.Add(int64(len(batch)))
}

// currencyPairs are the symbols this generator can quote. They are real pairs on
// purpose: a symbol invented to reach a count would trade against a price nobody
// else can check.
var currencyPairs = []string{"EURUSD", "GBPUSD", "USDJPY", "AUDUSD", "USDCAD", "NZDUSD", "USDCHF", "EURGBP"}

// symbolNames returns n distinct symbols, capped at the pairs that exist. Cycling
// past the end would put one symbol twice in the same quote batch, and the cache
// discards the second entry as not newer — a run configured for "20 symbols" would
// price 8 and discard 12 of every 20 entries, which reads like the service dropping
// quotes when it is the generator repeating them.
func symbolNames(n int) []string {
	if n > len(currencyPairs) {
		n = len(currencyPairs)
	}
	return currencyPairs[:n]
}

func newGenerator(p broker.Producer, res *results, c envConfig, accounts, symbols int, closeRate float64, balance decimal.Decimal) *generator {
	syms := symbolNames(symbols)
	accs := make([]account, accounts)
	for i := range accs {
		accs[i].userID = uuid.NewV7()
		if c.platform.Experiment != nil {
			accs[i].id = c.seedIDs[i]
		} else {
			accs[i].id = uuid.NewV7()
		}
	}
	return &generator{
		producer: p, res: res, cfg: c, symbols: syms, accounts: accs, closeRate: closeRate,
		balance: balance,
		open:    make(map[int][]uuid.UUID, accounts),
		rnd:     rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// startQuotes feeds the price stream the service needs: one batch per tick, every
// symbol, random-walking. A constant price would make every close zero P&L, which
// is fine for latency and useless for spotting arithmetic errors.
func (g *generator) startQuotes(ctx context.Context) {
	rng := rand.New(rand.NewSource(time.Now().UnixNano())) // owned only by the price feed
	prices := make(map[string]float64, len(g.symbols))
	for _, s := range g.symbols {
		prices[s] = 1 + float64(rng.Intn(200))/100
	}
	go func() {
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			batch := wire.QuoteBatch{Timestamp: time.Now().UnixNano()}
			for _, s := range g.symbols {
				mid := prices[s] * (1 + (rng.Float64()-0.5)*0.001)
				prices[s] = mid
				batch.Quotes = append(batch.Quotes, wire.Quote{
					Symbol: s,
					Ask:    quotePrice(mid * 1.0002),
					Bid:    quotePrice(mid * 0.9998),
				})
			}
			raw, err := batch.Marshal()
			if err != nil {
				continue
			}
			_ = g.producer.Produce(ctx, []broker.Message{{Topic: g.cfg.quotes, Value: raw}})
		}
	}()
}

// seed creates every account before the timed loop. Doing it here rather than in
// the loop keeps the measured rate honest: a CREATE_ACCOUNT is a different database
// shape from a place, and mixing them makes the number mean something else.
//
// The balance is the same for every account, which is what makes a small one useful:
// the margin on an order is amount x price / 10, so an account funded in the tens
// cannot support the orders this generator sends once it holds a few positions. That
// run measures refusals rather than throughput, and it is the only run that exercises
// the quota guard at all — a balance of a million never runs out at any rate a laptop
// can generate.
func (g *generator) seed(ctx context.Context) error {
	const chunk = 200
	for i := 0; i < len(g.accounts); i += chunk {
		end := min(i+chunk, len(g.accounts))
		msgs := make([]broker.Message, 0, end-i)
		for _, a := range g.accounts[i:end] {
			cmd, err := newCommand(wire.CreateAccount, wire.CreateAccountPayload{
				UserID:    a.userID,
				AccountID: a.id,
				Balance:   wire.NewAmount(g.balance),
			})
			if err != nil {
				return err
			}
			raw, err := cmd.Marshal()
			if err != nil {
				return err
			}
			msgs = append(msgs, broker.Message{
				Topic:   g.cfg.accounts,
				Key:     a.id.String(),
				Value:   raw,
				Headers: map[string]string{"loadgen": "seed"},
			})
		}
		if err := g.producer.Produce(ctx, msgs); err != nil {
			return fmt.Errorf("seed accounts: %w", err)
		}
		// Seeded commands are answers we will see on fx.trades, so they belong in
		// the total the report divides by; they are not timed, because they are
		// outside the measured window.
		g.sent.Add(int64(len(msgs)))
	}
	return nil
}

// run issues commands at a fixed rate. The ticker is the clock: a generator that
// sends as fast as it can measures its own speed, not the service's.
func (g *generator) run(ctx context.Context, rate int, duration time.Duration) error {
	t := time.NewTicker(time.Second / time.Duration(rate))
	defer t.Stop()

	deadline := time.Now().Add(duration)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if time.Now().After(deadline) {
				return nil
			}
			if err := g.one(); err != nil {
				return err
			}
		}
	}
}

// one sends a place or a close. A close is only issued for an order this generator
// placed and has not closed, so the workload never asks the service to close
// something it has never seen.
func (g *generator) one() error {
	idx := g.rnd.Intn(len(g.accounts))
	acc := g.accounts[idx]

	if g.rnd.Float64() < g.closeRate {
		g.openMu.Lock()
		ids := g.open[idx]
		if len(ids) > 0 {
			orderID := ids[len(ids)-1]
			g.open[idx] = ids[:len(ids)-1]
			g.openMu.Unlock()

			cmd, err := newCommand(wire.CloseOrder, wire.CloseOrderPayload{
				UserID:    acc.userID,
				AccountID: acc.id,
				CloseID:   uuid.NewV7(),
				OrderID:   orderID,
			})
			if err != nil {
				return err
			}
			return g.send(acc, cmd)
		}
		g.openMu.Unlock()
	}

	symbol := g.symbols[g.rnd.Intn(len(g.symbols))]
	side := wire.SideBuy
	if g.rnd.Intn(2) == 0 {
		side = wire.SideSell
	}
	orderID := uuid.NewV7()
	cmd, err := newCommand(wire.PlaceOrder, wire.PlaceOrderPayload{
		UserID:    acc.userID,
		AccountID: acc.id,
		OrderID:   orderID,
		Symbol:    symbol,
		Side:      side,
		Amount:    int64(1 + g.rnd.Intn(50)),
	})
	if err != nil {
		return err
	}
	g.openMu.Lock()
	g.open[idx] = append(g.open[idx], orderID)
	g.openMu.Unlock()
	return g.send(acc, cmd)
}

// send publishes a command this generator has already built. Its command_id is
// registered before the publish: an answer can arrive before the publish is
// acknowledged, and a late registration would read as an unanswered command.
func (g *generator) send(acc account, cmd wire.Command) error {
	raw, err := cmd.Marshal()
	if err != nil {
		return err
	}
	g.res.track(cmd.CommandID, time.Now())
	c := command{
		msg: broker.Message{
			Topic:   g.cfg.orders,
			Key:     acc.id.String(),
			Value:   raw,
			Headers: map[string]string{"loadgen": "run"},
		},
		id: cmd.CommandID,
	}
	// Sharded by account, so this command leaves after every command this
	// generator issued earlier for the same account.
	var shard int
	if p := g.cfg.platform.Experiment; p != nil {
		part, err := p.Partition(c.msg.Topic, c.msg.Key)
		if err != nil {
			return err
		}
		shard = part % len(g.queues)
	} else {
		shard = int(shardOf(acc.id) % uint64(len(g.queues)))
	}
	select {
	case g.queues[shard] <- c:
	default:
		// Out of room in the generator, not in the service.
		g.res.forget(cmd.CommandID)
		g.unsent.Add(1)
	}
	return nil
}

// newCommand builds a command through the contract's own builder rather than a
// hand-rolled envelope: this process's clock, a freshly minted command_id, and the
// schema version the generator speaks (docs/adr/fxts_common/0004). The payload types
// are the shared ones too, which is what makes a run measure the service rather than
// the generator's own guess at the wire: a payload this tool spelled differently
// would be reported as a service that cannot answer.
func newCommand(ct wire.CommandType, payload any) (wire.Command, error) {
	return wire.NewCommand(ct, wire.SourceUser, payload)
}

// quotePrice renders a generated price as an exact decimal. Money on the wire is a
// string, never a JSON float, and a generator that sent floats would be exercising a
// shape the service deliberately refuses. Five places is what a real feed carries;
// the contract's own scale is applied when the batch is encoded.
func quotePrice(v float64) wire.Amount {
	return wire.NewAmount(decimal.NewFromFloat(v).Round(5))
}

type results struct {
	mu       sync.Mutex
	pending  map[uuid.UUID]time.Time
	lat      []float64
	ok       int
	rejected map[string]int
	failed   int
}

func newResults() *results {
	return &results{pending: make(map[uuid.UUID]time.Time), rejected: make(map[string]int)}
}

// track records when a command was published, which is what the round trip is
// measured from. Only commands the timed loop sends are tracked: a seeded account
// is answered too, but it is not part of the measured rate.
func (r *results) track(id uuid.UUID, at time.Time) {
	r.mu.Lock()
	r.pending[id] = at
	r.mu.Unlock()
}

// forget drops a command whose publish failed, so it is not counted as unanswered.
func (r *results) forget(id uuid.UUID) {
	r.mu.Lock()
	delete(r.pending, id)
	r.mu.Unlock()
}

// handle records the round trip. Only accepted commands are timed: a rejection is a
// correct answer, and mixing refusals into a latency percentile makes the SLO number
// depend on how much load the generator chose to send.
func (r *results) handle(ctx context.Context, job broker.Job) error {
	now := time.Now()
	for _, m := range job.Msgs {
		var ev wire.Event
		if err := json.Unmarshal(m.Value, &ev); err != nil {
			continue
		}
		r.mu.Lock()
		switch ev.Status {
		case wire.StatusOK:
			if at, ok := r.pending[ev.CommandID]; ok {
				delete(r.pending, ev.CommandID)
				r.lat = append(r.lat, now.Sub(at).Seconds())
			}
			r.ok++
		case wire.StatusRejected:
			// A refusal is an answer: it leaves the pending set so it cannot read as
			// an unanswered command, but it is not timed — mixing refusals into a
			// latency percentile would make the SLO number depend on how much load
			// the generator chose to send.
			if _, ok := r.pending[ev.CommandID]; ok {
				delete(r.pending, ev.CommandID)
			}
			r.rejected[ev.ErrorCode]++
		case wire.StatusFailed:
			if _, ok := r.pending[ev.CommandID]; ok {
				delete(r.pending, ev.CommandID)
			}
			r.failed++
		}
		r.mu.Unlock()
	}
	return job.Commit()
}

// report separates what was published from what was measured. The seeded account
// creations are published before the window, so they are answered but not timed;
// dividing answers by them and rates by the windowed count is what keeps both
// numbers honest, and an "answered" figure above 100% means the two were mixed.
func (r *results) report(timed, published, unsent, publishErrs int64, window time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()

	sort.Float64s(r.lat)
	fmt.Printf("\npublished %d commands, %d of them inside %s: %.0f cmd/s\n",
		published, timed, window.Round(time.Millisecond), float64(timed)/window.Seconds())
	if unsent > 0 || publishErrs > 0 {
		fmt.Printf("the generator lost %d commands (queue full) and %d publishes failed\n", unsent, publishErrs)
	}
	fmt.Printf("answered OK %d, REJECTED %d, FAILED %d, unanswered %d\n",
		r.ok, sum(r.rejected), r.failed, len(r.pending))
	for code, n := range r.rejected {
		if n > 0 {
			fmt.Printf("  %-22s %d\n", code, n)
		}
	}
	if len(r.lat) == 0 {
		fmt.Println("no accepted commands to time — check that quotes are flowing and accounts exist")
		return
	}
	fmt.Printf("round trip p50 %s  p95 %s  p99 %s  max %s  (n=%d)\n",
		fmtDur(percentile(r.lat, 0.50)),
		fmtDur(percentile(r.lat, 0.95)),
		fmtDur(percentile(r.lat, 0.99)),
		fmtDur(time.Duration(r.lat[len(r.lat)-1]*float64(time.Second))),
		len(r.lat),
	)
	// Saturated throughput matters as much as latency: 2 000 cmd/s at p99 50ms with
	// 1 900 cmd/s actually answered is a service that is failing, slowly. A rejected
	// or failed command is still an answer, so the denominator counts all three.
	if published > 0 {
		answered := r.ok + sum(r.rejected) + r.failed
		fmt.Printf("answered %.1f%% of what was published\n", 100*float64(answered)/float64(published))
	}
}

func percentile(sorted []float64, q float64) time.Duration {
	i := int(math.Ceil(q*float64(len(sorted)))) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return time.Duration(sorted[i] * float64(time.Second))
}

func fmtDur(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("%.2fus", d.Seconds()*1e6)
	}
	return fmt.Sprintf("%.2fms", d.Seconds()*1e3)
}

func sum(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "loadgen:", err)
	os.Exit(1)
}
