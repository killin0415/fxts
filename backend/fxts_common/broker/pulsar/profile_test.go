package pulsar

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	api "github.com/apache/pulsar-client-go/pulsar"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/experiment"
)

func TestExperimentPulsarGateAndSends(t *testing.T) {
	for k, v := range map[string]string{"FXTS_EXPERIMENT_PROFILE": "A2", "RUN_ID": "r", "FXTS_TRADING_INSTANCES": "6", "SYSTEM": "pulsar", "FXTS_ACCOUNT_MAP": "../../experiment/fixtures/smoke-accounts.csv"} {
		t.Setenv(k, v)
	}
	p, e := experiment.Load("pulsar", "i")
	if e != nil {
		t.Fatal(e)
	}
	count := 6
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error(r.Method)
		}
		if strings.HasSuffix(r.URL.Path, "/health") {
			return
		}
		if strings.HasSuffix(r.URL.Path, "/partitions") {
			if r.URL.Query().Get("checkAllowAutoCreation") != "false" {
				t.Error("can create topics")
			}
			fmt.Fprintf(w, `{"partitions":%d}`, count)
			return
		}
		fmt.Fprint(w, "{}")
	}))
	defer srv.Close()
	ctx := context.Background()
	v, e := GateProfile(ctx, srv.URL, []string{"fx.orders"}, p)
	if e != nil {
		t.Fatal(e)
	}
	count = 1
	if _, e = GateProfile(ctx, srv.URL, []string{"fx.orders"}, p); e == nil {
		t.Fatal("accepted wrong count")
	}
	f := newProducerFactory(nil)
	prod := testProducer(f)
	prod.verified = v
	key := "01900000-0000-7000-8000-000000000001"
	ms := []broker.Message{{Topic: "fx.orders", Key: key, Value: []byte("wire")}, {Topic: "fx.orders", Key: "unknown"}}
	if e := prod.Produce(ctx, ms); e == nil || len(f.counts()) > 0 {
		t.Fatal("sent partially", e)
	}
	if e := prod.Produce(ctx, ms[:1]); e != nil {
		t.Fatal(e)
	}
	target := "persistent://public/default/fx.orders-partition-3"
	if f.producer(target) == nil {
		t.Fatal(f.counts())
	}
	sent := f.producer(target).sentMessages()
	if len(sent) != 1 || sent[0].Key != key || string(sent[0].Payload) != "wire" {
		t.Fatal(sent)
	}
	for topic, mode := range map[string]api.SubscriptionType{"fx.orders": api.Failover, "fx.quotes": api.Exclusive} {
		if got := consumerOptions(ConsumerOptions{Topic: topic, Verified: v, KeyShared: true}); got.Type != mode || got.KeySharedPolicy != nil {
			t.Fatal(got.Type)
		}
	}
}
