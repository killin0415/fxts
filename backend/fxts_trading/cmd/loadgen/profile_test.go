package main

import (
	"context"
	"strings"
	"testing"

	"github.com/shopspring/decimal"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
)

type seedProbe struct{ msgs []broker.Message }

func (s *seedProbe) Produce(_ context.Context, m []broker.Message) error {
	s.msgs = append(s.msgs, m...)
	return nil
}
func (*seedProbe) Close() error { return nil }
func TestSeedUsesMappedWireUUIDs(t *testing.T) {
	for k, v := range map[string]string{"FXTS_EXPERIMENT_PROFILE": "A2", "RUN_ID": "one", "FXTS_ACCOUNT_MAP": "../../../fxts_common/experiment/fixtures/smoke-accounts.csv", "FXTS_TRADING_INSTANCES": "6", "SYSTEM": "kafka", "MQ_KIND": "kafka", "KAFKA_BROKERS": "localhost:9092"} {
		t.Setenv(k, v)
	}
	c, e := loadEnv()
	if e != nil {
		t.Fatal(e)
	}
	ids, e := c.platform.Experiment.Accounts(3)
	if e != nil {
		t.Fatal(e)
	}
	p := new(seedProbe)
	c.seedIDs = ids
	g := newGenerator(p, newResults(), c, 3, 1, 0, decimal.NewFromInt(100))
	if e := g.seed(context.Background()); e != nil {
		t.Fatal(e)
	}
	if len(p.msgs) != 3 {
		t.Fatal(len(p.msgs))
	}
	for i, m := range p.msgs {
		if m.Key != ids[i].String() || !strings.Contains(string(m.Value), ids[i].String()) {
			t.Fatal(m)
		}
	}
}
