// Package config is the settings every service in this family reads the same way:
// which broker it talks to, that broker's endpoints, this instance's identity, and
// the address of its operational server.
//
// A service's own internal/config keeps what only it understands — its topics and
// subscription names, its database URL, its engine's ceilings. Platform is the part
// three services would otherwise copy from each other, including the rules about
// which of these values have no fallback.
//
// Ordinary services need only their image and environment. An explicitly selected
// experiment additionally requires the account mapping file named by the operator.
package config

import (
	"fmt"
	"net"
	"strings"

	"github.com/kurotail/fxts/backend/fxts_common/env"
	"github.com/kurotail/fxts/backend/fxts_common/experiment"
)

// BrokerKafka and BrokerPulsar are the two MQ_KIND values this family accepts.
// Both adapters are compiled into every service and the environment picks one,
// because the two brokers carry the same contract and a deploy is entitled to
// choose between them without rebuilding anything.
const (
	BrokerKafka  = "kafka"
	BrokerPulsar = "pulsar"
)

// Platform is the shared half of a service's configuration.
type Platform struct {
	Experiment *experiment.Profile
	// Service is the name this process publishes under: it prefixes every metric
	// name and appears in its logs. It is passed in by main rather than read from
	// the environment, because a service that could rename itself would stop
	// matching its own dashboards.
	Service string

	// BrokerKind is "kafka" or "pulsar". It is empty only for a service loaded
	// WithoutMQ that left MQ_KIND out; a typo is always an error,
	// because a mistyped kind that silently picked the other transport is a
	// process reading prices from somewhere nobody meant.
	BrokerKind string

	// KafkaBrokers is the bootstrap list, required when BrokerKind is kafka.
	KafkaBrokers []string

	// PulsarURL is the pulsar:// endpoint, required when BrokerKind is pulsar.
	PulsarURL string

	// PulsarAdminURL is the broker's HTTP admin endpoint, required whenever
	// BrokerKind is pulsar: the startup gate cannot ask whether the topics exist
	// without it, and neither can the lag metric say how far behind a consumer is
	// (docs/adr/fxts_common/0009).
	PulsarAdminURL string

	// InstanceID identifies this process, which is what makes a per-instance
	// subscription per-instance.
	InstanceID string

	// Host is the address the operational server binds.
	Host string

	// DebugPort is the port of the operational server: /healthz, /readyz,
	// /metrics and pprof. It is separate from a service's own API port so the
	// operational surface is never on the port callers reach.
	DebugPort string
}

// PlatformOption adjusts how LoadPlatform reads.
type PlatformOption func(*platformOptions)

type platformOptions struct {
	mqRequired bool
	debugPort  string
}

// WithoutMQ loads a service whose core API works without a broker. fxts_gateway's
// account API is that service: it answers without a broker, and calls RequireMQ
// before it serves anything that publishes or streams. A mistyped MQ_KIND is still
// fatal — an unset kind is a deploy that meant to leave the broker out.
func WithoutMQ() PlatformOption {
	return func(o *platformOptions) { o.mqRequired = false }
}

// WithDebugPort sets the port used when DEBUG_PORT is unset. It is a parameter
// rather than one shared default because the three services run on different ports
// in the same compose project.
func WithDebugPort(port string) PlatformOption {
	return func(o *platformOptions) { o.debugPort = port }
}

// LoadPlatform reads the shared settings from the environment.
func LoadPlatform(service string, opts ...PlatformOption) (Platform, error) {
	o := platformOptions{mqRequired: true, debugPort: "8090"}
	for _, opt := range opts {
		opt(&o)
	}

	p := Platform{
		Service:    service,
		InstanceID: env.InstanceID(),
		Host:       env.String("HOST", "0.0.0.0"),
		DebugPort:  env.String("DEBUG_PORT", o.debugPort),
	}

	kind := strings.ToLower(strings.TrimSpace(env.String("MQ_KIND", "")))
	switch {
	case kind == "":
		if o.mqRequired {
			return p, fmt.Errorf("config: MQ_KIND is not set (expected %q or %q)", BrokerKafka, BrokerPulsar)
		}
		// No kind and none required: a service whose core API works without a broker
		// loads, and says it has no broker.
	case kind != BrokerKafka && kind != BrokerPulsar:
		return p, fmt.Errorf("config: MQ_KIND must be %q or %q, got %q", BrokerKafka, BrokerPulsar, kind)
	}
	p.BrokerKind = kind
	profile, err := experiment.Load(kind, p.InstanceID)
	if err != nil {
		return p, err
	}
	p.Experiment = profile

	brokers, err := env.CSV("KAFKA_BROKERS")
	if err != nil {
		return p, fmt.Errorf("config: %w", err)
	}
	p.KafkaBrokers = brokers

	p.PulsarURL = strings.TrimSpace(env.String("PULSAR_URL", ""))
	p.PulsarAdminURL = strings.TrimSpace(env.String("PULSAR_ADMIN_URL", ""))

	// A kind that is named is checked against the endpoints it needs, even for a
	// service loaded WithoutMQ: naming a transport is a deploy that meant to use it.
	if p.HasMQ() {
		if err := p.RequireMQ(); err != nil {
			return p, err
		}
	}
	return p, nil
}

// RequireMQ reports what is missing for a broker to be usable: the kind, and the
// endpoints that kind needs. A service that loads WithoutMQ calls it before it
// serves anything that publishes or streams — starting without a broker would mean
// answering a GET that works and a POST that fails on every request.
//
// It is also what gates PULSAR_ADMIN_URL: on Pulsar the existence of a topic can
// only be asked over the admin API, so a service that cannot ask is a service that
// will subscribe to a name nobody created.
func (p Platform) RequireMQ() error {
	if p.BrokerKind == "" {
		return fmt.Errorf("config: MQ_KIND is not set (expected %q or %q)", BrokerKafka, BrokerPulsar)
	}
	switch p.BrokerKind {
	case BrokerKafka:
		if len(p.KafkaBrokers) == 0 {
			return fmt.Errorf("config: KAFKA_BROKERS is not set")
		}
	case BrokerPulsar:
		if p.PulsarURL == "" {
			return fmt.Errorf("config: PULSAR_URL is not set")
		}
		if p.PulsarAdminURL == "" {
			return fmt.Errorf("config: PULSAR_ADMIN_URL is not set — it is what the startup gate and the lag metric ask the broker through")
		}
	default:
		return fmt.Errorf("config: MQ_KIND must be %q or %q, got %q", BrokerKafka, BrokerPulsar, p.BrokerKind)
	}
	return nil
}

// HasMQ reports whether a broker is configured, for the paths that work either way.
func (p Platform) HasMQ() bool { return p.BrokerKind != "" }

// IsKafka and IsPulsar are the two questions a service's main asks to choose an
// adapter. Neither is a default: an unset kind is not kafka, it is a deploy that
// left MQ_KIND out.
func (p Platform) IsKafka() bool { return p.BrokerKind == BrokerKafka }

func (p Platform) IsPulsar() bool { return p.BrokerKind == BrokerPulsar }

// DebugAddr is the address the operational server listens on.
func (p Platform) DebugAddr() string { return net.JoinHostPort(p.Host, p.DebugPort) }
