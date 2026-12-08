// Command accountctl provisions a trading account for an existing user: it mints
// an account id, records that the user owns it, and publishes CREATE_ACCOUNT to
// fxts_trading. It is a maintainer's tool, not an endpoint — nobody creates an
// account over HTTP. See docs/adr/fxts_gateway/0001.
//
// It reads the same environment as the server, including TRADING_DATABASE_URL,
// which it uses only to confirm the command landed.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_gateway/internal/config"
	"fxts_gateway/internal/handler"
	"fxts_gateway/internal/mq"
	"fxts_gateway/internal/repo"
	"fxts_gateway/internal/service"
)

const (
	// defaultBalance is the seed a new account starts with, in quote currency.
	// Trading seeds quota from the same number, so this is also what the account
	// can commit on its first order. It is text rather than a decimal literal
	// because the flag is text: handler.ValidateBalance is what turns it into the
	// contract's money, and it is the same rule POST /orders answers a bad amount with.
	defaultBalance = "1000000"

	// provisionWait is how long to watch for fxts_trading to consume the command.
	// It travels through a topic, so the row appears when the consumer gets to it:
	// waiting a little turns "created" into something the operator can see rather
	// than an assumption.
	provisionWait = 10 * time.Second
	provisionPoll = 500 * time.Millisecond
)

func main() {
	if err := run(); err != nil {
		logger.L.Error("accountctl: " + err.Error())
		os.Exit(1)
	}
}

func run() error {
	var (
		userIDText = flag.String("user", "", "user id (uuid) to attach the account to")
		username   = flag.String("username", "", "username to attach the account to, instead of -user")
		alias      = flag.String("alias", "", "the label the user sees in GET /accounts; required")
		ensure     = flag.Bool("ensure", false, "reuse this user\x27s binding for the alias; if still unprovisioned, retry with the original seed")
		balance    = flag.String("balance", defaultBalance, "balance the account starts with, as a decimal")
	)
	flag.Parse()

	if err := config.Load(); err != nil {
		return err
	}
	if config.Platform.Experiment != nil {
		return fmt.Errorf("accountctl mints a new UUID; use loadgen to seed accounts from FXTS_ACCOUNT_MAP before trading")
	}
	if err := config.RequireMQ(); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := repo.Open(ctx, config.DatabaseURL, config.MaxConns)
	if err != nil {
		return err
	}
	defer db.Close()

	// Same idempotent DDL the server applies, so provisioning an account on a
	// database that has never served a request still works.
	if err := db.ApplySchema(ctx); err != nil {
		return err
	}

	userID, err := resolveUser(ctx, db, *userIDText, *username)
	if err != nil {
		return err
	}

	trading, err := repo.OpenTrading(ctx, config.TradingDatabaseURL, config.TradingDBMaxConns)
	if err != nil {
		return err
	}
	defer trading.Close()

	if err := trading.RequireViews(ctx); err != nil {
		return err
	}

	// The same startup rule the server follows, over the one topic this tool
	// publishes to: topics are created by the deployment, with the partition count
	// fxts_trading was built for, and a name nobody created is refused here rather
	// than published to (docs/adr/fxts_common/0003).
	verified, err := mq.Gate(ctx, []string{config.TopicAccounts})
	if err != nil {
		return err
	}

	producer, err := mq.Producer(verified)
	if err != nil {
		return err
	}
	defer producer.Close()

	provisioner, err := service.NewProvisioner(repo.NewBindings(db), repo.NewGatewayReader(trading), producer, config.TopicAccounts)
	if err != nil {
		return err
	}

	// What the operator typed is held to the same rules the API answers a caller
	// with, before anything is minted or published: a wrongly typed alias or seed
	// should be a message at the terminal, not a binding and a command nobody can
	// undo (see docs/adr/fxts_gateway/0001).
	label, err := handler.ValidateAlias(*alias)
	if err != nil {
		return err
	}
	seed, err := handler.ValidateBalance(*balance)
	if err != nil {
		return err
	}

	provision := provisioner.Provision
	if *ensure {
		provision = provisioner.Ensure
	}
	binding, err := provision(ctx, userID, label, seed)
	if err != nil {
		return err
	}
	message, seedField := "accountctl: account bound and published", "balance"
	if *ensure {
		message, seedField = "accountctl: account binding ready", "requested_seed"
	}
	logger.L.Info(message,
		"account_id", binding.AccountID.String(),
		"user_id", binding.UserID.String(),
		"alias", binding.Alias,
		seedField, wire.Text(seed.Money),
		"topic", config.TopicAccounts,
	)

	return reportProvisioned(ctx, provisioner, binding.AccountID)
}

// resolveUser accepts either form of identity, because a maintainer knows a
// username and the API returns an id. Exactly one must be given: two that
// disagree would mean attaching an account to whichever flag happened to be read
// first.
func resolveUser(ctx context.Context, db *repo.DB, idText, username string) (uuid.UUID, error) {
	if (idText == "") == (username == "") {
		return uuid.UUID{}, errors.New("accountctl: give exactly one of -user or -username")
	}
	if idText != "" {
		id, err := uuid.Parse(idText)
		if err != nil {
			return uuid.UUID{}, fmt.Errorf("accountctl: -user is not a uuid: %w", err)
		}
		return id, nil
	}

	users := repo.NewUsers(db)
	user, err := users.GetByUsername(ctx, strings.ToLower(username))
	if err != nil {
		if errors.Is(err, repo.ErrNoUser) {
			return uuid.UUID{}, fmt.Errorf("accountctl: no user named %q; create it with POST /users first", username)
		}
		return uuid.UUID{}, err
	}
	return user.ID, nil
}

type provisionObserver interface {
	IsProvisioned(context.Context, uuid.UUID) (bool, error)
}

// reportProvisioned waits for the account to appear in fxts_trading's view and
// says so either way. A timeout is not a failure of the command: it means the
// consumer has not reached it yet, and the account is bound either way.
func reportProvisioned(ctx context.Context, provisioner provisionObserver, accountID uuid.UUID) error {
	watch, cancel := context.WithTimeout(ctx, provisionWait)
	defer cancel()
	reportEnd := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		logger.L.Warn("accountctl: not provisioned yet; the command is published and the account is bound",
			"account_id", accountID.String(), "waited", provisionWait)
		return nil
	}

	ticker := time.NewTicker(provisionPoll)
	defer ticker.Stop()

	for {
		provisioned, err := provisioner.IsProvisioned(watch, accountID)
		if err != nil {
			if watch.Err() != nil {
				return reportEnd()
			}
			return err
		}
		if provisioned {
			logger.L.Info("accountctl: fxts_trading has the account", "account_id", accountID.String())
			return nil
		}

		select {
		case <-watch.Done():
			return reportEnd()
		case <-ticker.C:
		}
	}
}
