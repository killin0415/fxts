package main

import (
	"context"
	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/shopspring/decimal"
	"math/rand"
	"testing"
	"time"
)

type quoteProbe chan struct{}

func (p quoteProbe) Produce(ctx context.Context, msgs []broker.Message) error {
	select {
	case p <- struct{}{}:
	case <-ctx.Done():
	}
	return nil
}
func (quoteProbe) Close() error { return nil }

func TestQuoteFeedDoesNotConsumeCommandRNG(t *testing.T) {
	p := make(quoteProbe)
	g := newGenerator(p, newResults(), envConfig{}, 1, 2, 0, decimal.Zero)
	const seed = 42
	g.rnd = rand.New(rand.NewSource(seed))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g.startQuotes(ctx)
	select {
	case <-p:
	case <-time.After(3 * time.Second):
		t.Fatal("no price batch")
	}
	if got, want := g.rnd.Int63(), rand.New(rand.NewSource(seed)).Int63(); got != want {
		t.Fatalf("price goroutine consumed command RNG: %d != %d", got, want)
	}
}
