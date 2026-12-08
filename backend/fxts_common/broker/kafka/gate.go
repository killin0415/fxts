package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/experiment"
)

// Gate checks that the broker is reachable and that every topic the service
// needs already exists, and returns an error naming what is missing. When they
// all exist it returns them as the set a Producer or Consumer may use
// (broker.Topics), which is what makes those refuse a name nobody created instead
// of asking the broker for one.
//
// It runs once at startup and nothing else. A service that starts without a
// price feed or without somewhere to send a close is a process that looks healthy
// while watching nothing, so the alternative — keep running and report it — is
// worse. See docs/adr/fxts_common/0003.
//
// Partition counts are deliberately not checked. The topics are a one-shot's or an
// operator's to create and the contract says what they carry, not how they are
// spread; a partition count that changed would make this gate fail on a correct
// cluster.
func Gate(ctx context.Context, brokers []string, topics []string) (*broker.Topics, error) {
	return GateProfile(ctx, brokers, topics, nil)
}

// GateProfile also checks the complete partition layout when B03 is active.
func GateProfile(ctx context.Context, brokers []string, topics []string, p *experiment.Profile) (*broker.Topics, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequestTimeoutOverhead(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: connect: %w", err)
	}
	defer client.Close()

	if err := client.Ping(ctx); err != nil {
		return nil, fmt.Errorf("kafka: broker unreachable at %s: %w", strings.Join(brokers, ","), err)
	}

	req := kmsg.NewMetadataRequest()
	req.AllowAutoTopicCreation = false
	for _, t := range topics {
		tt := kmsg.NewMetadataRequestTopic()
		name := t
		tt.Topic = &name
		req.Topics = append(req.Topics, tt)
	}
	resp, err := client.Request(ctx, &req)
	if err != nil {
		return nil, fmt.Errorf("kafka: topic metadata: %w", err)
	}
	mr, ok := resp.(*kmsg.MetadataResponse)
	if !ok {
		return nil, errors.New("kafka: unexpected metadata response")
	}

	return verifiedMetadata(mr, topics, p)
}
func verifiedMetadata(mr *kmsg.MetadataResponse, topics []string, p *experiment.Profile) (*broker.Topics, error) {
	byName := make(map[string]int16, len(mr.Topics))
	for _, t := range mr.Topics {
		if t.Topic == nil {
			continue
		}
		byName[*t.Topic] = t.ErrorCode
		if p != nil && t.ErrorCode == 0 {
			want, err := p.Count(*t.Topic)
			if err != nil {
				return nil, err
			}
			if len(t.Partitions) != want {
				return nil, fmt.Errorf("kafka: %s has %d partitions, want %d", *t.Topic, len(t.Partitions), want)
			}
			seen := make([]bool, want)
			for _, part := range t.Partitions {
				if part.ErrorCode != 0 || part.Partition < 0 || int(part.Partition) >= want || seen[part.Partition] {
					return nil, fmt.Errorf("kafka: invalid partition metadata on %s", *t.Topic)
				}
				seen[part.Partition] = true
			}
		}
	}

	var missing []string
	for _, t := range topics {
		code, ok := byName[t]
		if !ok || code != 0 {
			// A topic the broker does not know answers with its error code rather
			// than an absent entry, and both mean the same thing here. The code is
			// named because "3" is not something an operator can act on.
			missing = append(missing, fmt.Sprintf("%s (%s)", t, codeName(code)))
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return nil, fmt.Errorf("kafka: topics do not exist: %s — they are created by a one-shot or an operator before the service starts, and nothing here creates them (docs/adr/fxts_common/0003)", strings.Join(missing, ", "))
	}
	return broker.NewProfileTopics(p, topics...), nil
}

// codeName renders a Kafka protocol error code as its name. kerr holds the whole
// table, so a code this file has never seen is still reported by what the broker
// called it.
func codeName(code int16) string {
	if e := kerr.TypedErrorForCode(code); e != nil {
		return e.Message
	}
	return "NO_ERROR"
}
