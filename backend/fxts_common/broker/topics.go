package broker

import (
	"errors"

	"github.com/kurotail/fxts/backend/fxts_common/experiment"
)

// ErrTopicNotVerified says a topic the service was asked to publish to or
// subscribe was never confirmed to exist. It names the remedy because the person
// reading it needs to know who creates topics: a one-shot job in the deploy
// stack, or an operator — never the process.
var ErrTopicNotVerified = errors.New("topic does not exist and the service does not create topics: create it before starting (docs/adr/fxts_common/0003)")

// Topics is the set of names a Gate confirmed already exist on the broker.
//
// It is carried into a Producer because asking a broker for a topic is how topics
// get created by accident, and neither transport lets the process decline on its
// own. Kafka creates a topic when the broker has auto-creation switched on, which
// is the cluster-wide setting a development broker runs with. Pulsar's Go client
// offers no client-side option at all: `pulsar.ProducerOptions` in
// pulsar-client-go v0.21.0 has no field for it, so the decision belongs to the
// namespace's policy — and that policy also carries a topic type, so a topic
// conjured here would be non-partitioned while fx.orders and fx.trades are
// partitioned (docs/adr/fxts_common/0002). Refusing locally is the only way the service can
// guarantee the rule rather than depend on the broker's config.
//
// The rule it enforces is the startup contract in docs/adr/fxts_common/0003: the topics exist
// before the process starts, and a missing one is a fatal error rather than a
// topic the service makes.
type Topics struct {
	names   map[string]struct{}
	profile *experiment.Profile
}

// NewTopics is the set for names. A running process gets one back from Gate;
// building one by hand is what a test does when there is no broker to ask.
func NewTopics(names ...string) *Topics {
	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		set[name] = struct{}{}
	}
	return &Topics{names: set}
}

// NewProfileTopics binds the routing contract to the names approved by a gate.
func NewProfileTopics(p *experiment.Profile, names ...string) *Topics {
	t := NewTopics(names...)
	t.profile = p
	return t
}
func (t *Topics) Experiment() *experiment.Profile {
	if t == nil {
		return nil
	}
	return t.profile
}

// Has reports whether name is in the set. A nil receiver knows nothing, which is
// the state of a producer that was never gated: it publishes nothing anywhere.
func (t *Topics) Has(name string) bool {
	if t == nil {
		return false
	}
	_, ok := t.names[name]
	return ok
}
