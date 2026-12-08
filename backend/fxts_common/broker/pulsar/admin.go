package pulsar

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// admin is the broker's HTTP admin API, used for the two facts the Pulsar client
// cannot answer: whether a topic exists, and how far behind a subscription is.
//
// It is a hand-rolled HTTP client rather than a dependency. The Go client ships
// no admin package in the version the service uses, and the surface needed here is
// two GETs — a topic's partition metadata and a partition's stats — so a third
// module would buy nothing.
//
// There is no authentication. Trading's Pulsar profile runs unauthenticated, and
// a token-protected cluster needs its own decision about where a token comes
// from; refusing to guess that here is the same reasoning config.go applies to
// everything else.
type admin struct {
	baseURL          string
	readOnlyMetadata bool
	client           *http.Client
}

// adminTimeout bounds one admin request. Lag polling runs on its own goroutine,
// so a slow admin API delays a metric and nothing else; the gate is the one place
// it holds up a startup, and five seconds there is a startup message an operator
// can read rather than a hang.
const adminTimeout = 5 * time.Second

// errorBodyLimit caps how much of a broker's error body is repeated back. Pulsar
// puts the actionable part — `Topic not found`, `Namespace does not exist` — in
// the first line.
const errorBodyLimit = 200

func newAdmin(baseURL string) *admin {
	return &admin{
		baseURL: baseURL,
		client:  &http.Client{Timeout: adminTimeout},
	}
}

// adminReply is one admin response, with the broker's explanation already read.
//
// The reason is read eagerly because the only thing a non-200 is kept for is
// naming it in an error, and a body nobody drains is a connection nobody reuses.
type adminReply struct {
	status int
	// note is the status plus the broker's own reason, ready to put in an error.
	note string
	// body is non-nil only for a 200, and the caller closes it.
	body io.ReadCloser
}

// healthy asks the broker's health endpoint.
//
// A broker that answers the Pulsar protocol but not its admin API is still
// usable for producing, so this is a gate on the gate: without it, the topic check
// below would report every topic as missing on a broker that is merely not
// answering HTTP.
func (a *admin) healthy(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()

	reply, err := a.get(ctx, "/admin/v2/brokers/health")
	if err != nil {
		return fmt.Errorf("pulsar: broker admin not reachable at %s: %w", a.baseURL, err)
	}
	// Pulsar answers 204 here; some builds answer 200 with an empty body.
	if reply.status != http.StatusNoContent && reply.status != http.StatusOK {
		return fmt.Errorf("pulsar: broker admin at %s answered %s", a.baseURL, reply.note)
	}
	return nil
}

// topicMetadata is the broker's answer about a topic's existence and partitioning.
//
// `/partitions` is the endpoint that carries it, and it is the only one that
// answers for both shapes a topic can have: a partitioned topic reports its
// partition count, an ordinary one reports 0. There is no `/metadata` endpoint —
// Pulsar answers 404 there for a topic that exists — and `stats` on a partitioned
// topic's own name is 404 as well, which is why the two reads below are written
// against `/partitions` and per-partition `stats`.
type topicMetadata struct {
	Partitions int `json:"partitions"`
	// Deleted marks a topic that existed and was removed: Pulsar keeps its
	// metadata, so a plain 200 here is not evidence that publishing to it works.
	Deleted bool `json:"deleted"`
}

// metadata asks whether the broker knows this topic and how it is partitioned.
//
// It deliberately asks for metadata rather than subscribing or producing: both of
// those conjure a topic when the namespace allows auto-creation, which is exactly
// what the startup gate exists to refuse, and Pulsar standalone's namespace does.
func (a *admin) metadata(ctx context.Context, topic TopicName) (topicMetadata, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()

	path := topic.AdminPath() + "/partitions"
	if a.readOnlyMetadata {
		path += "?checkAllowAutoCreation=false"
	}
	reply, err := a.get(ctx, path)
	if err != nil {
		return topicMetadata{}, false, fmt.Errorf("pulsar: topic metadata for %s: %w", topic, err)
	}
	if reply.status == http.StatusNotFound {
		// 404 is the broker's honest answer for a topic nobody created, and the
		// only answer here that means "missing" rather than "cannot tell".
		return topicMetadata{}, false, nil
	}
	if reply.status != http.StatusOK {
		return topicMetadata{}, false, fmt.Errorf("pulsar: topic metadata for %s: %s", topic, reply.note)
	}
	defer reply.body.Close()

	var meta topicMetadata
	if err := json.NewDecoder(reply.body).Decode(&meta); err != nil {
		return topicMetadata{}, false, fmt.Errorf("pulsar: topic metadata for %s: %w", topic, err)
	}
	return meta, true, nil
}

// exists reports whether the topic is one the broker knows.
func (a *admin) exists(ctx context.Context, topic TopicName) (bool, error) {
	meta, found, err := a.metadata(ctx, topic)
	if err != nil || !found {
		return false, err
	}
	return !meta.Deleted, nil
}

// topicStats is the part of a topic's stats the service reads. It is read per
// partition for a partitioned topic, so there is no aggregate to merge here.
type topicStats struct {
	Subscriptions map[string]subscriptionStats `json:"subscriptions"`
}

// subscriptionStats is the part of a subscription's stats the service reports.
type subscriptionStats struct {
	// MsgBacklog is the messages this subscription has not acknowledged. That is
	// the Pulsar analogue of records behind a high watermark: it counts what this
	// instance still has to work through, including anything redelivered after a
	// nack.
	MsgBacklog int64 `json:"msgBacklog"`
}

// stats reads one topic's stats. The second result is whether the broker knows the
// topic at all, which is a different finding from a subscription it has not named.
func (a *admin) stats(ctx context.Context, topic TopicName) (topicStats, bool, error) {
	reply, err := a.get(ctx, topic.AdminPath()+"/stats")
	if err != nil {
		return topicStats{}, false, fmt.Errorf("pulsar: topic stats for %s: %w", topic, err)
	}
	if reply.status == http.StatusNotFound {
		return topicStats{}, false, nil
	}
	if reply.status != http.StatusOK {
		return topicStats{}, false, fmt.Errorf("pulsar: topic stats for %s: %s", topic, reply.note)
	}
	defer reply.body.Close()

	var stats topicStats
	if err := json.NewDecoder(reply.body).Decode(&stats); err != nil {
		return topicStats{}, false, fmt.Errorf("pulsar: topic stats for %s: %w", topic, err)
	}
	return stats, true, nil
}

// backlog reports how many messages this subscription is behind on this topic.
//
// The second result distinguishes "the broker named our subscription and it is at
// zero" from "the broker named no such subscription yet". Only the first is a
// measurement: reporting a subscription that does not exist as zero lag would
// make a consumer that never subscribed look caught up, which is the same lie this
// service refuses on Kafka.
//
// A partitioned topic is summed from its partitions, because that is the only shape
// the broker serves stats in there. A partition the broker no longer knows about is
// a finding rather than a zero: half a topic's backlog measured is a lag reading
// that looks better than the truth.
func (a *admin) backlog(ctx context.Context, topic TopicName, subscription string) (int64, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()

	meta, found, err := a.metadata(ctx, topic)
	if err != nil {
		return 0, false, err
	}
	if !found || meta.Deleted {
		// The topic existed at the gate and is gone now. That is a finding, not a
		// measurement, so it is reported as one.
		return 0, false, fmt.Errorf("pulsar: topic %s no longer exists", topic)
	}

	if meta.Partitions <= 0 {
		stats, exists, err := a.stats(ctx, topic)
		if err != nil {
			return 0, false, err
		}
		if !exists {
			return 0, false, fmt.Errorf("pulsar: topic %s no longer exists", topic)
		}
		sub, named := stats.Subscriptions[subscription]
		return sub.MsgBacklog, named, nil
	}

	var total int64
	named := false
	for i := 0; i < meta.Partitions; i++ {
		part := topic.partition(i)
		stats, exists, err := a.stats(ctx, part)
		if err != nil {
			return 0, false, err
		}
		if !exists {
			return 0, false, fmt.Errorf("pulsar: partition %s of %s no longer exists", part, topic)
		}
		if sub, ok := stats.Subscriptions[subscription]; ok {
			total += sub.MsgBacklog
			named = true
		}
	}
	return total, named, nil
}

func (a *admin) get(ctx context.Context, path string) (adminReply, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.baseURL+path, nil)
	if err != nil {
		return adminReply{}, err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return adminReply{}, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyLimit))
		_ = resp.Body.Close()
		note := resp.Status
		if text := strings.TrimSpace(string(body)); text != "" {
			note += ": " + text
		}
		return adminReply{status: resp.StatusCode, note: note}, nil
	}
	return adminReply{status: resp.StatusCode, body: resp.Body}, nil
}

// delete asks the admin API to remove something, and reads the answer the way get
// does: a refusal's reason is the thing a caller has to see, and a body nobody drains
// is a connection nobody reuses. There is no body worth keeping on success.
func (a *admin) delete(ctx context.Context, path string) (adminReply, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, a.baseURL+path, nil)
	if err != nil {
		return adminReply{}, err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return adminReply{}, err
	}
	defer resp.Body.Close()

	note := resp.Status
	body, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyLimit))
	if text := strings.TrimSpace(string(body)); text != "" {
		note += ": " + text
	}
	return adminReply{status: resp.StatusCode, note: note}, nil
}

// subscriptionDropRetry is the pause between attempts to delete a subscription that
// still has a consumer connected to it.
const subscriptionDropRetry = 200 * time.Millisecond

// DropSubscription removes one subscription from a broker, on the whole topic rather
// than on a partition, so a partitioned topic's cursors go in one call.
//
// The client cannot do this for the subscription types the service uses: a Shared or
// Key_Shared cursor belongs to the subscription rather than to the consumer asking for
// it to go away, and the broker answers `Unconnected or shared consumer attempting to
// unsubscribe`. So the admin API is the only way to undo a subscribe, which is what
// lets whoever subscribes under a throwaway name — a test measuring one subscription —
// leave no cursor, and no retained messages behind it.
//
// It keeps asking while the broker says a consumer is still connected, because a
// Close is asynchronous from the broker's side of the connection. ctx bounds that: a
// deadline that runs out while the broker still refuses is returned as an error rather
// than a subscription nobody noticed.
//
// Nothing in the running service calls it, and that is the point: the process's own
// subscriptions outlive it on purpose, which is how a restart resumes where it stopped.
// Its caller is whoever subscribes under a throwaway name — the integration tests —
// for whom a subscribe that cannot be undone is garbage left in trading's topics.
func DropSubscription(ctx context.Context, adminURL, topic, subscription string) error {
	name, err := ParseTopic(topic)
	if err != nil {
		return err
	}

	a := newAdmin(adminURL)
	path := name.AdminPath() + "/subscription/" + url.PathEscape(subscription)

	for {
		reply, err := a.delete(ctx, path)
		if err != nil {
			return fmt.Errorf("pulsar: deleting subscription %s from %s: %w", subscription, name, err)
		}

		// 204 is "gone". 404 means the broker does not know this subscription — which
		// is what whoever shares this one sees after the first consumer's cleanup
		// removed it — and there is nothing left to delete either way.
		if reply.status == http.StatusNoContent || reply.status == http.StatusNotFound {
			return nil
		}

		// 412 is `Subscription has active connected consumers`: the consumer is on its
		// way out, so this is worth asking again. Any other refusal is the broker
		// declining for a reason this function cannot wait out.
		if reply.status != http.StatusPreconditionFailed {
			return fmt.Errorf("pulsar: deleting subscription %s from %s: %s", subscription, name, reply.note)
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("pulsar: deleting subscription %s from %s: %s, and the consumer would not go away: %w",
				subscription, name, reply.note, ctx.Err())
		case <-time.After(subscriptionDropRetry):
		}
	}
}
