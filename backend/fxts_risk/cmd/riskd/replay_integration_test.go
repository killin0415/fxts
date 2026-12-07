//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/kurotail/fxts/backend/fxts_common/itest"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// These three reusable, single-partition test topics are deliberately not the
// command topics. Do not run two copies simultaneously on the same broker.
// We leave them for reuse, use new groups, and measure from the current end.
// No topic deletion or broker-wide reset is needed on a persistent dev stack.
const replayTopic = "fxts-test-risk-retained-"

func TestRiskdRetainedWithdrawalAfterHealthySnapshot(t *testing.T) {
	itest.Require(t)
	if os.Getenv("FXTS_REPLAY_TEST_CHILD") == "1" {
		main()
		return
	}
	ownerDSN, readDSN := os.Getenv("TEST_DATABASE_OWNER_URL"), os.Getenv("TEST_DATABASE_URL")
	if ownerDSN == "" || readDSN == "" || os.Getenv("KAFKA_BROKERS") == "" {
		t.Skip("set TEST_DATABASE_OWNER_URL, TEST_DATABASE_URL and KAFKA_BROKERS for the disposable replay fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	f := newReplayKafka(t, ctx)
	id, orderID := uuid.New(), uuid.New()
	readOnly, changeBalance := replayAccount(t, ctx, ownerDSN, readDSN, id, orderID)
	group := itest.Name("risk-replay")
	trades, quotes, orders := replayTopic+"trades", replayTopic+"quotes", replayTopic+"orders"
	// The incumbent stands in for the previous trade-group member. It checks
	// in at a durable frontier, then holds its final poll across the restart.
	// This pins the next record in Kafka until the new daemon has priced its
	// startup snapshot. No sleeps or cross-topic timestamp ordering.
	marker := f.send(trades, []byte("checkpoint"))
	incumbent, err := kgo.NewClient(kgo.SeedBrokers(f.brokers...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(trades),
		kgo.ConsumeStartOffset(kgo.NewOffset().At(marker)), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
	require.NoError(t, err)
	release := sync.OnceFunc(incumbent.CloseAllowingRebalance)
	defer release()
	poll := incumbent.PollRecords(ctx, 1)
	require.NoError(t, poll.Err())
	require.Len(t, poll.Records(), 1)
	r := poll.Records()[0]
	require.Equal(t, marker, r.Offset)
	require.NoError(t, incumbent.CommitRecords(ctx, r))

	changeBalance(1)
	old := f.send(trades, replayWithdrawal(t, id, 1))
	changeBalance(100)
	before := f.end(orders)
	addr := startReplayRiskd(t, ctx, readOnly, group, trades, quotes, orders)
	quote := []byte(fmt.Sprintf(`{"timestamp":%d,"quotes":[{"symbol":"REPLAYFX","ask":"1.0000000000","bid":"1.0000000000"}]}`, time.Now().UnixNano()))
	q := f.send(quotes, quote)
	f.awaitCommit(group+"-quotes", quotes, q+1)
	require.Eventually(t, func() bool {
		resp, err := http.Get(addr + "/metrics")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		return err == nil && strings.Contains(string(b), "\nfxts_risk_accounts_evaluated 1\n")
	}, 10*time.Second, 50*time.Millisecond, "the startup book did not evaluate its healthy position")
	require.Equal(t, before, f.end(orders), "healthy startup emitted a command")
	release()
	f.awaitCommit(group, trades, old+1)
	require.Equal(t, before, f.end(orders), "a retained pre-deposit withdrawal liquidated a healthy account")

	changeBalance(1)
	fresh := f.send(trades, replayWithdrawal(t, id, 1))
	f.awaitCommit(group, trades, fresh+1)
	require.Equal(t, before+1, f.end(orders), "a genuinely committed breach must close exactly one position")
	reader, err := kgo.NewClient(kgo.SeedBrokers(f.brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{orders: {0: kgo.NewOffset().At(before)}}))
	require.NoError(t, err)
	defer reader.Close()
	out := reader.PollRecords(ctx, 1)
	require.NoError(t, out.Err())
	require.Len(t, out.Records(), 1)
	cmd, err := wire.ParseEnvelope(out.Records()[0].Value)
	require.NoError(t, err)
	require.Equal(t, wire.ForceClose, cmd.CommandType)
	payload, err := wire.ParseCloseOrder(cmd.Payload)
	require.NoError(t, err)
	require.Equal(t, id, payload.AccountID)
	require.Equal(t, orderID, payload.OrderID)
}

func replayWithdrawal(t *testing.T, id uuid.UUID, balance int) []byte {
	t.Helper()
	amount, err := wire.AmountOf(strconv.Itoa(balance))
	require.NoError(t, err)
	quota, err := wire.AmountOf(strconv.Itoa(balance - 10))
	require.NoError(t, err)
	delta, err := wire.AmountOf("-99")
	require.NoError(t, err)
	ev, err := wire.NewEvent(wire.Command{CommandID: uuid.New(), CommandType: wire.UpdateBalance, Source: wire.SourceAccountCtl}, id, time.Now(),
		wire.AccountData{AccountID: id.String(), BalanceAfter: amount, QuotaAfter: quota, Delta: &delta})
	require.NoError(t, err)
	b, err := json.Marshal(ev)
	require.NoError(t, err)
	return b
}

// Use real trading tables and the deployed read-only role. Filter the private
// schema's views to the test UUID so the daemon cannot decide on anyone else.
func replayAccount(t *testing.T, ctx context.Context, ownerDSN, readDSN string, id, order uuid.UUID) (string, func(int)) {
	t.Helper()
	owner, err := pgx.Connect(ctx, ownerDSN)
	require.NoError(t, err)
	t.Cleanup(func() { owner.Close(context.Background()) })
	cfg, err := pgx.ParseConfig(readDSN)
	require.NoError(t, err)
	schema := "replay_" + strings.ReplaceAll(id.String(), "-", "")
	_, err = owner.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_, err := owner.Exec(clean, "DROP SCHEMA "+schema+" CASCADE")
		require.NoError(t, err)
		_, err = owner.Exec(clean, "DELETE FROM public.orders WHERE order_id=$1", order.String())
		require.NoError(t, err)
		_, err = owner.Exec(clean, "DELETE FROM public.accounts WHERE account_id=$1", id.String())
		require.NoError(t, err)
	})
	role := pgx.Identifier{cfg.User}.Sanitize()
	_, err = owner.Exec(ctx, "GRANT USAGE ON SCHEMA "+schema+" TO "+role)
	require.NoError(t, err)
	for _, name := range []string{"gateway_accounts", "gateway_orders"} {
		_, err = owner.Exec(ctx, fmt.Sprintf("CREATE VIEW %s.%s AS SELECT * FROM public.%s WHERE account_id='%s'::uuid", schema, name, name, id))
		require.NoError(t, err)
		_, err = owner.Exec(ctx, "GRANT SELECT ON "+schema+"."+name+" TO "+role)
		require.NoError(t, err)
	}
	now := time.Now().UnixNano()
	_, err = owner.Exec(ctx, `INSERT INTO public.accounts(account_id,user_id,balance,quota,status,created_at,updated_at)
 VALUES ($1,$2,100,90,'ACTIVE',$3,$3)`, id.String(), uuid.New().String(), now)
	require.NoError(t, err)
	_, err = owner.Exec(ctx, `INSERT INTO public.orders(order_id,account_id,symbol,side,amount,order_quote,margin,status,created_at,updated_at)
 VALUES ($1,$2,'REPLAYFX','BUY',1000,1,10,'OPEN',$3,$3)`, order.String(), id.String(), now)
	require.NoError(t, err)
	u, err := url.Parse(readDSN)
	require.NoError(t, err)
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String(), func(balance int) {
		_, err := owner.Exec(ctx, `UPDATE public.accounts SET balance=$2,quota=$2::numeric-10,updated_at=$3 WHERE account_id=$1`, id.String(), strconv.Itoa(balance), time.Now().UnixNano())
		require.NoError(t, err)
	}
}

func startReplayRiskd(t *testing.T, ctx context.Context, dsn, group, trades, quotes, orders string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	bin := os.Getenv("TEST_RISKD_BINARY")
	var args []string
	if bin == "" {
		bin, err = os.Executable()
		require.NoError(t, err)
		args = []string{"-test.run=^TestRiskdRetainedWithdrawalAfterHealthySnapshot$"}
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = append(os.Environ(), "FXTS_REPLAY_TEST_CHILD=1", "MQ_KIND=kafka", "TRADING_DATABASE_URL="+dsn, "HOST=127.0.0.1", "DEBUG_PORT="+strconv.Itoa(port),
		"TOPIC_ORDERS="+orders, "TOPIC_TRADES="+trades, "TOPIC_QUOTES="+quotes, "GROUP_TRADES="+group, "GROUP_QUOTES="+group+"-quotes", "INSTANCE_ID="+group,
		"SYNC_INTERVAL=1h", "QUOTE_MAX_AGE=2m", "STOPOUT_LEVEL=0.5")
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	httpClient := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		resp, err := httpClient.Get("http://" + addr + "/readyz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == 200
	}, 15*time.Second, 50*time.Millisecond, "riskd was not ready")
	return "http://" + addr
}

type replayKafka struct {
	t       *testing.T
	ctx     context.Context
	c       *kgo.Client
	brokers []string
}

func newReplayKafka(t *testing.T, ctx context.Context) *replayKafka {
	t.Helper()
	brokers := itest.Brokers(t)
	// Pin only the test probes to named-topic offset APIs; the daemon uses its
	// normal negotiated API versions and its own producer and consumers.
	c, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.MaxVersions(kversion.V2_4_0()))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	create := kmsg.NewPtrCreateTopicsRequest()
	for _, s := range []string{"trades", "quotes", "orders"} {
		row := kmsg.NewCreateTopicsRequestTopic()
		row.Topic = replayTopic + s
		row.NumPartitions = 1
		row.ReplicationFactor = 1
		create.Topics = append(create.Topics, row)
	}
	res, err := create.RequestWith(ctx, c)
	require.NoError(t, err)
	require.Len(t, res.Topics, 3)
	for _, row := range res.Topics {
		require.Contains(t, []int16{0, 36}, row.ErrorCode, "create %s", row.Topic)
	} // TOPIC_ALREADY_EXISTS on a repeat
	return &replayKafka{t, ctx, c, brokers}
}
func (f *replayKafka) send(topic string, b []byte) int64 {
	f.t.Helper()
	r := &kgo.Record{Topic: topic, Value: b}
	require.NoError(f.t, f.c.ProduceSync(f.ctx, r).FirstErr())
	return r.Offset
}
func (f *replayKafka) end(topic string) int64 {
	f.t.Helper()
	req := kmsg.NewPtrListOffsetsRequest()
	p := kmsg.NewListOffsetsRequestTopicPartition()
	p.Partition = 0
	p.Timestamp = -1
	req.Topics = []kmsg.ListOffsetsRequestTopic{{Topic: topic, Partitions: []kmsg.ListOffsetsRequestTopicPartition{p}}}
	r, err := req.RequestWith(f.ctx, f.c)
	require.NoError(f.t, err)
	require.Len(f.t, r.Topics, 1)
	require.Len(f.t, r.Topics[0].Partitions, 1)
	part := r.Topics[0].Partitions[0]
	require.Zero(f.t, part.ErrorCode)
	return part.Offset
}
func (f *replayKafka) awaitCommit(group, topic string, want int64) {
	f.t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: []int32{0}}}
	req.Groups = []kmsg.OffsetFetchRequestGroup{{Group: group, Topics: []kmsg.OffsetFetchRequestGroupTopic{{Topic: topic, Partitions: []int32{0}}}}}
	require.Eventually(f.t, func() bool {
		r, err := req.RequestWith(f.ctx, f.c)
		if err != nil {
			return false
		}
		return len(r.Topics) == 1 && len(r.Topics[0].Partitions) == 1 && r.Topics[0].Partitions[0].ErrorCode == 0 && r.Topics[0].Partitions[0].Offset >= want
	}, 30*time.Second, 50*time.Millisecond, "Kafka group %s did not reach %s offset %d", group, topic, want)
}
