package kafka

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/experiment"
)

func TestExperimentKafkaValidationAndRecord(t *testing.T) {
	for k, v := range map[string]string{"FXTS_EXPERIMENT_PROFILE": "A1", "RUN_ID": "r", "FXTS_TRADING_INSTANCES": "6", "SYSTEM": "kafka", "FXTS_ACCOUNT_MAP": "../../experiment/fixtures/smoke-accounts.csv"} {
		t.Setenv(k, v)
	}
	p, e := experiment.Load("kafka", "i")
	if e != nil {
		t.Fatal(e)
	}
	verified := broker.NewProfileTopics(p, "fx.orders")
	prod := Producer{verified: verified}
	key := "01900000-0000-7000-8000-000000000001"
	msgs := []broker.Message{{Topic: "fx.orders", Key: key}, {Topic: "fx.orders", Key: "unknown"}}
	if err := prod.Produce(context.Background(), msgs); err == nil {
		t.Fatal("partial send")
	}
	rs, e := prod.records(msgs[:1])
	if e != nil || rs[0].Partition != 3 || string(rs[0].Key) != key {
		t.Fatal(rs, e)
	}
	name := "fx.orders"
	mr := kmsg.NewMetadataResponse()
	mr.Topics = []kmsg.MetadataResponseTopic{{Topic: &name}}
	for _, n := range []int{0, 1, 6} {
		mr.Topics[0].Partitions = nil
		for i := 0; i < n; i++ {
			mr.Topics[0].Partitions = append(mr.Topics[0].Partitions, kmsg.MetadataResponseTopicPartition{Partition: int32(i)})
		}
		_, err := verifiedMetadata(&mr, []string{name}, p)
		if (err == nil) != (n == 6) {
			t.Fatal(n, err)
		}
	}
	if _, err := verifiedMetadata(&mr, []string{"fx.trades"}, p); err == nil {
		t.Fatal("accepted missing")
	}
}
