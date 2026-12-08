package experiment

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

func base(t *testing.T) *Profile {
	t.Helper()
	for k, v := range map[string]string{"FXTS_EXPERIMENT_PROFILE": "A2", "RUN_ID": "r1", "FXTS_TRADING_INSTANCES": "6", "SYSTEM": "pulsar", "MQ_KIND": "pulsar", "FXTS_ACCOUNT_MAP": "fixtures/smoke-accounts.csv"} {
		t.Setenv(k, v)
	}
	p, err := Load("pulsar", "t1")
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func TestBaselineAndIsolation(t *testing.T) {
	p := base(t)
	if p.OrderMode != "Failover" || p.Group("trading", "orders", "") != "b03-A2.r1.trading.orders" || p.Group("trading", "quotes", "t2") != "b03-A2.r1.trading.quotes.t2" {
		t.Fatal(p)
	}
	for _, kv := range [][2]string{{"FXTS_ORDER_SUBSCRIPTION", "Key_Shared"}, {"FXTS_ORDER_SUBSCRIPTION", "Shared"}, {"FXTS_TRADING_INSTANCES", "12"}, {"SYSTEM", "kafka"}, {"BROKER_TYPE", "kafka"}, {"RUN_ID", "a.b"}, {"FXTS_EXPERIMENT_PROFILE", "A3"}, {"TOPIC_TRADES", "fx.orders"}, {"GROUP_QUOTES", "normal"}} {
		t.Run(kv[0]+kv[1], func(t *testing.T) {
			t.Setenv(kv[0], kv[1])
			if _, err := Load("pulsar", "t1"); err == nil {
				t.Fatal("accepted", kv)
			}
		})
	}
	t.Setenv("FXTS_EXPERIMENT_PROFILE", "A2b")
	t.Setenv("FXTS_TRADING_INSTANCES", "12")
	if _, err := Load("pulsar", "t1"); err == nil {
		t.Fatal("implicit Key_Shared")
	}
	t.Setenv("FXTS_ORDER_SUBSCRIPTION", "Key_Shared")
	b, err := Load("pulsar", "t1")
	if err != nil || b.Group("trading", "orders", "") == p.Group("trading", "orders", "") {
		t.Fatal(b, err)
	}
	t.Setenv("SYSTEM", "kafka")
	if _, err := Load("kafka", "t1"); err == nil {
		t.Fatal("Kafka A2b")
	}
	t.Setenv("FXTS_EXPERIMENT_PROFILE", "")
	if p, err := Load("", ""); p != nil || err != nil {
		t.Fatal("ordinary startup read experiment env")
	}
}
func TestMappingAndTopicShapes(t *testing.T) {
	p := base(t)
	ids, err := p.Accounts(6)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		for _, topic := range []string{"fx.orders", "fx.accounts", "fx.trades"} {
			part, err := p.Partition(topic, id.String())
			if err != nil || part != (20001+i)%6 {
				t.Fatal(id, part, err)
			}
			if _, err := p.Partition(topic, ""); err == nil {
				t.Fatal("missing key")
			}
		}
	}
	if _, err := p.Accounts(7); err == nil {
		t.Fatal("synthesized unmapped UUIDs")
	}
	for _, topic := range []string{"fx.quotes", "fx.quotes.dlq", "fx.orders.dlq", "fx.accounts.dlq"} {
		if n, e := p.Partition(topic, "any"); e != nil || n != 0 {
			t.Fatal(n, e)
		}
	}
}
func TestRejectInvalidFixtures(t *testing.T) {
	b, err := os.ReadFile("fixtures/smoke-accounts.csv")
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	rows := strings.Split(strings.TrimSpace(s), "\n")
	for i, src := range []string{strings.Join(rows[:6], "\n"), s + rows[1], strings.Replace(s, "20002", "20001", 1), strings.Replace(s, "000000000002", "000000000001", 1), strings.Replace(s, ",3", ",9", 1), strings.Replace(s, "20001", "-1", 1), strings.Replace(s, "20001", "25005", 1), strings.Replace(s, "20001", "9223372036854775808", 1), strings.Replace(s, ",3", ",2", 1), strings.Replace(s, "-7000", "-4000", 1), strings.Replace(s, "-8000", "-1000", 1), strings.Replace(s, "logical_id", "logical", 1)} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			if _, e := parseAccounts(strings.NewReader(src)); e == nil {
				t.Fatal("accepted invalid mapping")
			}
		})
	}
}
