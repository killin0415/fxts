// Package mq chooses the broker adapter this deployment named, and nothing else.
//
// The two binaries in cmd/ — the server and accountctl — publish through the same
// seam and are held to the same startup rule, so the choice of adapter lives here
// rather than being written twice and drifting. What stays out is the policy that
// belongs to a caller: which topics to ask the gate about, and how a stream's
// consumer is configured (cmd/server's stream.go and docs/adr/fxts_gateway/0007).
//
// The shared module deliberately publishes no retry or error classification
// (docs/adr/fxts_common/0008), and it does not choose an adapter for you: main.go
// says which kind it is talking to, which is the only place that knows.
package mq

import (
	"context"
	"fmt"
	"fxts_gateway/internal/config"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/broker/kafka"
	"github.com/kurotail/fxts/backend/fxts_common/broker/pulsar"
)

// Gate asks the configured broker whether every topic exists, and hands back what
// it confirmed. Adapters refuse a topic that is not in that set, so nothing can
// publish or subscribe to a name nobody created (docs/adr/fxts_common/0003).
//
// One pass over all the topics is the point: a process that started against some of
// them answers requests about the missing one with something other than a refusal
// to start, which is the failure an operator cannot see from outside.
func Gate(ctx context.Context, topics []string) (*broker.Topics, error) {
	switch {
	case config.Platform.IsKafka():
		return kafka.GateProfile(ctx, config.Platform.KafkaBrokers, topics, config.Platform.Experiment)
	case config.Platform.IsPulsar():
		return pulsar.GateProfile(ctx, config.Platform.PulsarAdminURL, topics, config.Platform.Experiment)
	}
	return nil, unsupported()
}

// Producer builds the publisher over the gated topic set. It is the shared
// batch-shaped seam: internal/service hands it one command per call.
func Producer(verified *broker.Topics) (broker.Producer, error) {
	switch {
	case config.Platform.IsKafka():
		p, err := kafka.NewProducer(config.Platform.KafkaBrokers, verified)
		if err != nil {
			return nil, fmt.Errorf("mq: producer: %w", err)
		}
		return p, nil
	case config.Platform.IsPulsar():
		p, err := pulsar.NewProducer(config.Platform.PulsarURL, verified)
		if err != nil {
			return nil, fmt.Errorf("mq: producer: %w", err)
		}
		return p, nil
	}
	return nil, unsupported()
}

// ConsumerOptions is what a caller says about one consumer; the endpoints and the
// gated set come from the environment, because a consumer pointed somewhere else
// than the process was configured for is a different deployment.
type ConsumerOptions struct {
	Topic        string
	Group        string
	Verified     *broker.Topics
	KeyShared    bool
	FromEarliest bool
	// ReceiverSize is the adapter's own buffer. It is only asked of Pulsar, whose
	// consumer holds messages before this process reads them.
	ReceiverSize int
}

// Consumer builds one consumer over the gated set. Both stream consumers are named
// per instance — a Kafka group and a Pulsar subscription that both carry InstanceID
// — because a stream that received a share of a topic looks healthy and is wrong
// (docs/adr/fxts_gateway/0007).
func Consumer(opts ConsumerOptions) (broker.Consumer, error) {
	switch {
	case config.Platform.IsKafka():
		c, err := kafka.NewConsumer(kafka.ConsumerOptions{
			Brokers:      config.Platform.KafkaBrokers,
			Group:        opts.Group,
			Topics:       []string{opts.Topic},
			Verified:     opts.Verified,
			FromEarliest: opts.FromEarliest,
		})
		if err != nil {
			return nil, fmt.Errorf("mq: consumer for %s: %w", opts.Topic, err)
		}
		return c, nil
	case config.Platform.IsPulsar():
		c, err := pulsar.NewConsumer(pulsar.ConsumerOptions{
			URL:          config.Platform.PulsarURL,
			AdminURL:     config.Platform.PulsarAdminURL,
			Topic:        opts.Topic,
			Verified:     opts.Verified,
			Subscription: opts.Group,
			KeyShared:    opts.KeyShared,
			FromEarliest: opts.FromEarliest,
			ReceiverSize: opts.ReceiverSize,
		})
		if err != nil {
			return nil, fmt.Errorf("mq: consumer for %s: %w", opts.Topic, err)
		}
		return c, nil
	}
	return nil, unsupported()
}

// unsupported names the one refusal no switch here can reach: config.Load has
// already refused a MQ_KIND that is not kafka or pulsar, so arriving here means a
// process skipped Load.
func unsupported() error {
	return fmt.Errorf("mq: unsupported MQ_KIND %q", config.Platform.BrokerKind)
}
