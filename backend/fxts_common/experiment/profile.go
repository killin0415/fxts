// Package experiment defines the opt-in B03 application profile. The UUID on
// the wire never becomes an integer; only its producer partition is mapped.
package experiment

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/env"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

const Partitions = 6

// Account ranges in the experiment plan: KRM 1..20000; normal 20001..25000.
const maxLogicalID = 25000

var token = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

type mapping struct {
	ids    []uuid.UUID // preserve operator CSV order for loadgen account selection
	byKey  map[string]int
	hasKRM bool
}

type Profile struct {
	Name, RunID, OrderMode string
	accounts               mapping
	kind                   string
	topics                 map[string]int
}

// Load reads nothing from the experiment configuration unless opted in.
// kind is the validated MQ_KIND; SYSTEM is the runner's cross-check.
func Load(kind, instance string) (*Profile, error) {
	name := os.Getenv("FXTS_EXPERIMENT_PROFILE")
	if name == "" {
		return nil, nil
	}
	run := os.Getenv("RUN_ID")
	if !token.MatchString(run) || !token.MatchString(instance) {
		return nil, fmt.Errorf("experiment: RUN_ID and instance ID must be 1-64 letters, digits, '_' or '-'")
	}
	if kind != "kafka" && kind != "pulsar" || os.Getenv("SYSTEM") != kind {
		return nil, fmt.Errorf("experiment: SYSTEM must match MQ_KIND kafka or pulsar")
	}
	if old := os.Getenv("BROKER_TYPE"); old != "" && old != kind {
		return nil, fmt.Errorf("experiment: conflicting BROKER_TYPE and MQ_KIND")
	}
	instances := os.Getenv("FXTS_TRADING_INSTANCES")
	mode := os.Getenv("FXTS_ORDER_SUBSCRIPTION")
	switch name {
	case "A1", "A2":
		if instances != "6" {
			return nil, fmt.Errorf("experiment: %s requires six Trading instances", name)
		}
		if kind == "pulsar" {
			if mode != "" && mode != "Failover" {
				return nil, fmt.Errorf("experiment: %s requires Failover, not %q", name, mode)
			}
			mode = "Failover"
		} else {
			if mode != "" {
				return nil, fmt.Errorf("experiment: Kafka uses a group, not %q", mode)
			}
			mode = "group"
		}
	case "A2b":
		if instances != "12" || kind != "pulsar" || mode != "Key_Shared" {
			return nil, fmt.Errorf("experiment: A2b requires Pulsar, 12 Trading instances and explicit Key_Shared")
		}
	default:
		return nil, fmt.Errorf("experiment: unknown profile %q", name)
	}
	for _, k := range []string{"GROUP_ORDERS", "GROUP_ACCOUNTS", "GROUP_QUOTES", "GROUP_TRADES"} {
		if os.Getenv(k) != "" {
			return nil, fmt.Errorf("experiment: unset %s; cursor names are scoped to profile/run", k)
		}
	}

	p := &Profile{Name: name, RunID: run, OrderMode: mode, kind: kind, topics: map[string]int{}}
	for _, t := range []struct {
		name string
		n    int
		dlq  bool
	}{
		{env.String("TOPIC_ORDERS", wire.TopicOrders), 6, true},
		{env.String("TOPIC_ACCOUNTS", wire.TopicAccounts), 6, true},
		{env.String("TOPIC_TRADES", wire.TopicTrades), 6, false},
		{env.String("TOPIC_QUOTES", wire.TopicQuotes), 1, true},
	} {
		names := map[string]int{t.name: t.n}
		if t.dlq {
			names[wire.DLQTopic(t.name)] = 1
		}
		for name, n := range names {
			k := p.canonical(name)
			if _, exists := p.topics[k]; exists {
				return nil, fmt.Errorf("experiment: topic %q reused for multiple roles", k)
			}
			p.topics[k] = n
		}
	}
	f, e := os.Open(os.Getenv("FXTS_ACCOUNT_MAP"))
	if e != nil {
		return nil, fmt.Errorf("FXTS_ACCOUNT_MAP: %w", e)
	}
	defer f.Close()
	p.accounts, e = parseAccounts(f)
	if e != nil {
		return nil, fmt.Errorf("FXTS_ACCOUNT_MAP: %w", e)
	}
	return p, nil
}

func parseAccounts(src io.Reader) (mapping, error) {
	m := mapping{byKey: map[string]int{}}
	logical := map[int64]bool{}
	seen := [Partitions]bool{}
	r := csv.NewReader(src)
	header, e := r.Read()
	if e != nil || !slices.Equal(header, []string{"logical_id", "account_uuid", "partition"}) {
		return m, fmt.Errorf("expected logical_id,account_uuid,partition header")
	}
	for row := 2; ; row++ {
		rec, e := r.Read()
		if e == io.EOF {
			break
		}
		if e != nil {
			return m, e
		}
		id, e := strconv.ParseInt(rec[0], 10, 64)
		if e != nil || id <= 0 || id > maxLogicalID || strconv.FormatInt(id, 10) != rec[0] || logical[id] {
			return m, fmt.Errorf("row %d: invalid or repeated logical_id (expected 1..25000)", row)
		}
		key := rec[1]
		u, e := uuid.Parse(key)
		_, exists := m.byKey[key]
		if e != nil || u.String() != key || key[14] != '7' || !strings.ContainsRune("89ab", rune(key[19])) || exists {
			return m, fmt.Errorf("row %d: invalid or repeated canonical UUIDv7", row)
		}
		part := int(id % Partitions)
		if rec[2] != strconv.Itoa(part) {
			return m, fmt.Errorf("row %d: partition must be logical_id %% 6 (%d)", row, part)
		}
		logical[id] = true
		if id <= 20000 {
			m.hasKRM = true
		}
		seen[part] = true
		m.ids = append(m.ids, u)
		m.byKey[key] = part
	}
	if slices.Contains(seen[:], false) {
		return m, fmt.Errorf("account mapping must cover all six partitions")
	}
	return m, nil
}

// ReadNormalAccounts reads the normal-only subset exported for a replay. A
// routing map may also contain Risk's accounts; it is not an order allowlist.
// Reject a mixed export instead of silently changing the input sequence.
func ReadNormalAccounts(src io.Reader) ([]uuid.UUID, error) {
	m, err := parseAccounts(src)
	if err != nil {
		return nil, err
	}
	if m.hasKRM {
		return nil, fmt.Errorf("normal account list includes a KRM logical ID (1..20000)")
	}
	return m.ids, nil
}

// Accounts returns UUIDs for seeding in mapping order, never invented IDs.
func (p *Profile) Accounts(n int) ([]uuid.UUID, error) {
	if n < 1 || n > len(p.accounts.ids) {
		return nil, fmt.Errorf("experiment: -accounts %d outside mapping capacity 1..%d", n, len(p.accounts.ids))
	}
	return slices.Clone(p.accounts.ids[:n]), nil
}

func (p *Profile) Group(service, role, instance string) string {
	name := "b03-" + p.Name + "." + p.RunID + "." + service + "." + role
	if instance != "" {
		name += "." + instance
	}
	return name
}

func (p *Profile) canonical(name string) string {
	if p.kind == "pulsar" {
		name = strings.TrimPrefix(name, "persistent://")
		if !strings.Contains(name, "/") {
			name = "public/default/" + name
		}
	}
	return name
}

func (p *Profile) Count(topic string) (int, error) {
	n, ok := p.topics[p.canonical(topic)]
	if !ok {
		return 0, fmt.Errorf("experiment: unexpected topic %q", topic)
	}
	return n, nil
}

func (p *Profile) Partition(topic, key string) (int, error) {
	n, e := p.Count(topic)
	if e != nil || n == 1 {
		return 0, e
	}
	i, ok := p.accounts.byKey[key]
	if !ok {
		return 0, fmt.Errorf("experiment: unmapped account UUID %q on %s", key, topic)
	}
	return i, nil
}
