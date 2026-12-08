package pulsar

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/experiment"
)

// Gate checks that the broker's admin API answers and that every topic this
// service needs already exists, and returns an error naming what is missing.
// When they all exist it returns them as the set a Producer may publish to
// (broker.Topics): the check at startup is what makes a producer's later refusal
// possible, so nothing in the process can ask a broker for a topic nobody created.
//
// It runs once at startup and nothing else, for the same reason Kafka's does: a
// service that starts without a price feed, or without somewhere to send a close,
// is a process that looks healthy while watching nothing (docs/adr/fxts_common/0003).
//
// The admin URL is asked rather than derived from the `pulsar://` endpoint: the
// two are different ports on a different protocol, and guessing one from the
// other is the kind of default config.go refuses (docs/adr/fxts_common/0009).
//
// Partition counts are read, but only to ask the broker the right question — a
// partitioned topic answers about its partitions and nothing at its own name. They
// are not checked against anything: whoever operates the cluster creates the
// topics, and the contract says what they carry rather than how they are spread.
func Gate(ctx context.Context, adminURL string, topics []string) (*broker.Topics, error) {
	return GateProfile(ctx, adminURL, topics, nil)
}

// GateProfile verifies pre-created partitions without a lookup, subscribe or send.
func GateProfile(ctx context.Context, adminURL string, topics []string, p *experiment.Profile) (*broker.Topics, error) {
	a := newAdmin(adminURL)
	a.readOnlyMetadata = p != nil
	if err := a.healthy(ctx); err != nil {
		return nil, err
	}

	var missing []string
	// The set carries both spellings of each name — as configured, and as the
	// broker's full topic name — so a caller that hands an adapter either one is
	// still held to what was checked.
	verified := append([]string{}, topics...)
	for _, t := range topics {
		// A topic name the service cannot parse is a misconfiguration, and it is
		// reported as itself rather than as a topic the broker happens to be
		// missing.
		name, err := ParseTopic(t)
		if err != nil {
			return nil, err
		}
		meta, found, err := a.metadata(ctx, name)
		ok := found && !meta.Deleted
		if err != nil {
			return nil, err
		}
		if !ok {
			missing = append(missing, name.String())
		}
		if ok && p != nil {
			want, err := p.Count(name.String())
			if err != nil {
				return nil, err
			}
			if meta.Partitions != want {
				return nil, fmt.Errorf("pulsar: %s has %d partitions, want %d", name, meta.Partitions, want)
			}
			for i := 0; i < want; i++ {
				physical := name.partition(i)
				_, found, err := a.stats(ctx, physical)
				if err != nil {
					return nil, err
				}
				if !found {
					missing = append(missing, physical.String())
				}
			}
		}
		verified = append(verified, name.String())
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		// A fresh stack creates these with a one-shot before anything starts. They
		// are the operator's topics, and a subscribe or a send here would create one
		// instead — a topic nobody publishes to, watched by a process that reports
		// itself healthy.
		return nil, fmt.Errorf("pulsar: topics do not exist: %s — they are created by a one-shot or an operator before the service starts, "+
			"and the service will not let a client conjure empty ones nobody publishes to (docs/adr/fxts_common/0003)",
			strings.Join(missing, ", "))
	}
	return broker.NewProfileTopics(p, verified...), nil
}
