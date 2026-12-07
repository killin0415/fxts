// Package broker is the transport seam this family of services consumes from and
// publishes to. Kafka and Pulsar sit behind it, so nothing above this package
// knows about offsets, partitions as objects, subscription types or
// acknowledgment models, and `MQ_KIND` picks which one the process talks to.
//
// The seam is batch-shaped and commit-oriented: a Consumer hands the service a
// Job of messages, and the Job's Commit function belongs to the Handler — it is
// called once, after the work those messages carried has been finished, and never
// for work that could not be finished. Committing a quote batch whose closes were
// never sent would lose the decision, not just the message.
//
// Adapters are chosen in a service's own main: nothing here decides which
// transport a process uses, and a producer never retries business work. A failed publish is
// reported, and the decision it carried is re-made by the service on its next
// pass (docs/adr/fxts_common/0008).
//
// Every adapter is gated: a Producer or Consumer refuses a topic name that Gate
// did not confirm exists, because neither transport lets a process decline to
// create one (docs/adr/fxts_common/0002, docs/adr/fxts_common/0003).
package broker

import (
	"context"
	"time"
)

// Message is one transport message.
type Message struct {
	Topic       string
	Key         string
	Value       []byte
	Headers     map[string]string
	PublishTime time.Time
	// ID is the transport's own handle for this message. The service never
	// inspects it.
	ID any
}

// Job is a run of messages delivered in arrival order. On Kafka that is one
// partition's poll; Pulsar hands one message per Job and names no partition,
// because a Shared or Key_Shared subscription decides what a key routes to and
// that is not something the service reasons about.
type Job struct {
	Topic     string
	Partition int32
	Msgs      []Message
	// Commit acknowledges exactly these messages. Call it once, after the work
	// is finished. Returning an error means the broker will redeliver, which the
	// services here tolerate: applying the same event twice changes nothing, and
	// trading deduplicates a re-sent FORCE_CLOSE on its close_id.
	Commit func() error
}

// Handler processes a Job and owns its acknowledgment: it calls Job.Commit once
// the Job's work is finished, and does not commit work it could not finish.
//
// Blocking inside a Handler is how backpressure reaches the broker. Kafka stops
// polling that partition and Pulsar stops being asked for more, so lag grows
// rather than memory. Lag growing is the intended failure mode — it is also what
// the consumer lag metric exists to show.
type Handler func(ctx context.Context, job Job) error

// Consumer delivers Jobs for its topics until ctx is cancelled.
type Consumer interface {
	Start(ctx context.Context, handler Handler) error
	Close() error
	// Lag reports what this instance has not consumed yet, summed per topic:
	// records behind the high watermark on Kafka, the subscription's backlog on
	// Pulsar. A dead or stalled consumer shows here before it shows anywhere else,
	// because the account view goes stale quietly.
	Lag() map[string]int64
}

// Producer publishes messages. Implementations send once and report what the
// broker said: there is no internal retry, and a failed publish means the
// decision it carried is retried on the next evaluation pass.
type Producer interface {
	Produce(ctx context.Context, msgs []Message) error
	Close() error
}
