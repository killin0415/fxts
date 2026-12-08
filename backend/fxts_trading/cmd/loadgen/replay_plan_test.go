package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const examplePlan = "testdata/replay/a2.json"

// Exercise the actual entry point. Invalid broker configuration makes an
// accidental smoke startup observable even on a machine with no broker.
func TestLoadgenModeRouting(t *testing.T) {
	if os.Getenv("B04_TEST_ENTRYPOINT") == "1" {
		// The parent passes "-test.run=... --" before the loadgen arguments.
		os.Args = append([]string{"loadgen"}, os.Args[3:]...)
		flag.CommandLine = flag.NewFlagSet("loadgen", flag.ExitOnError)
		main()
		os.Exit(0)
	}
	t.Setenv("B04_TEST_ENTRYPOINT", "1")
	t.Setenv("MQ_KIND", "invalid-test-broker")
	for _, tc := range []struct {
		args    []string
		success bool
		want    string
	}{
		{[]string{"replay-plan", "-manifest", examplePlan, "-limit", "1"}, true, `"mode":"plan-only"`},
		{[]string{"replay-plan", "-manifest", "missing.json"}, false, "missing.json"},
		{[]string{"replay-plna"}, false, "unexpected argument"},
		{[]string{"-duration", "120s", "replay-plan"}, false, "unexpected argument"},
	} {
		cmd := exec.Command(os.Args[0], append([]string{"-test.run=^TestLoadgenModeRouting$", "--"}, tc.args...)...)
		out, err := cmd.CombinedOutput()
		if (err == nil) != tc.success || !strings.Contains(string(out), tc.want) {
			t.Fatalf("loadgen %v: %v, %s", tc.args, err, out)
		}
	}
}

func preview(t *testing.T, path string, args ...string) (planSummary, string) {
	t.Helper()
	var out, info bytes.Buffer
	err := runReplayPlan(append([]string{"-manifest", path, "-intents"}, args...), &out, &info)
	if err != nil {
		t.Fatal(err)
	}
	var s planSummary
	if err := json.Unmarshal(info.Bytes(), &s); err != nil {
		t.Fatal(err)
	}
	if digest := fmt.Sprintf("%x", sha256.Sum256(out.Bytes())); digest != s.IntentSHA256 {
		t.Fatalf("digest of emitted intents %s != summary %s", digest, s.IntentSHA256)
	}
	return s, out.String()
}

func TestReplaySameIntentsAcrossBrokerEnvironments(t *testing.T) {
	var first, firstHash string
	for i, system := range []string{"kafka", "pulsar"} {
		t.Setenv("MQ_KIND", system)
		t.Setenv("SYSTEM", system)
		t.Setenv("RUN_ID", "unrelated-"+system)
		s, rows := preview(t, examplePlan, "-limit", "1000")
		if s.Mode != "plan-only" || s.Intents != 1000 || s.Open+s.Close != s.Intents || s.Scheduled != 1200 {
			t.Fatalf("not the planned 1,000-intent prefix: %+v", s)
		}
		if i != 0 && (first != rows || firstHash != s.IntentSHA256) {
			t.Fatal("broker or run identity leaked into logical plan")
		}
		first, firstHash = rows, s.IntentSHA256
	}
	want, err := os.ReadFile("testdata/replay/first-1000.sha256")
	if err != nil || firstHash != strings.TrimSpace(string(want)) {
		t.Fatalf("intent contract drift: got %s; fixture: %s (%v)", firstHash, want, err)
	}
}

func TestReplayIntentFieldsAndA2Window(t *testing.T) {
	s, rows := preview(t, examplePlan)
	if s.Scheduled != 1200 || s.Intents != s.Scheduled || s.StartMS != 600000 || s.EndMS != 1200000 {
		t.Fatal(s)
	}
	accounts, pairs, sides := map[string]int{}, map[string]int{}, map[string]int{}
	lines := strings.Split(strings.TrimSpace(rows), "\n")
	if len(lines) != 1200 {
		t.Fatal(len(lines))
	}
	for i, line := range lines {
		var in replayIntent
		if err := json.Unmarshal([]byte(line), &in); err != nil {
			t.Fatal(err)
		}
		if in.Seq != int64(i) || in.ReplayNS != 600_000_000_000+int64(i)*500_000_000 || in.Units != 1000 {
			t.Fatalf("intent %d (including both sides of the gap): %+v", i, in)
		}
		if in.Type != "OPEN" && in.Type != "CLOSE" {
			t.Fatal(in)
		}
		// There is no fill/book in this test. A close must still be present.
		if i == 0 && in.Type != "CLOSE" {
			t.Fatalf("fixture starts with a close and no positions, got %+v", in)
		}
		accounts[in.Account]++
		pairs[in.Pair]++
		sides[in.Side]++
	}
	if len(accounts) != 6 || pairs["EURUSD"] == 0 || pairs["GBPUSD"] == 0 || sides["BUY"] == 0 || sides["SELL"] == 0 || s.Close < 300 || s.Close > 420 {
		t.Fatalf("unexpected distribution: %+v %v %v %v", s, accounts, pairs, sides)
	}
}

func TestReplayA1RatesAndNoFallback(t *testing.T) {
	for _, percent := range []int64{20, 50, 80} {
		w, err := (replayManifest{Experiment: "A1", DBOnly: 1000, Percent: percent}).window()
		if err != nil || w.startMS != 0 || w.endMS != 240000 || w.slots() != 240*10*percent {
			t.Fatal(percent, w, err)
		}
	}
	// A real ceiling need not give a whole number of orders per second.
	w, err := (replayManifest{Experiment: "A1", DBOnly: 7, Percent: 20}).window()
	if err != nil || w.slots() != 336 || w.offset(7) != 5_000_000_000 {
		t.Fatal(w, err)
	}
	for _, m := range []replayManifest{
		{Experiment: "A1", Percent: 20}, {Experiment: "A1", DBOnly: 1000, Percent: 30},
		{Experiment: "A1", DBOnly: 1000, Percent: 20, A2Rate: 1}, {Experiment: "A2"},
		{Experiment: "A2", DBOnly: 1, A2Rate: 5}, {Experiment: "A2b", A2Rate: 5},
	} {
		if _, err := m.window(); err == nil {
			t.Fatal("accepted", m)
		}
	}
}

func TestReplayLoadedWarmupLeavesA2MeasurementIntact(t *testing.T) {
	w, err := (replayManifest{Experiment: "A2", A2Rate: 2, Warmup: 30, Drain: 4}).window()
	if err != nil {
		t.Fatal(err)
	}
	if w.offset(0) != 570_000_000_000 || w.phase(59) != "warmup" || w.phase(60) != "measure" ||
		w.offset(60) != 600_000_000_000 || w.offset(660) != 900_000_000_000 ||
		w.offset(w.slots()-1) != 1199_500_000_000 || w.drainEndMS != 1204000 {
		t.Fatal("lost the gap, warm-up slots, last half-second, or drain boundary", w)
	}
	w, err = (replayManifest{Experiment: "A1", DBOnly: 7, Percent: 20, Warmup: 1, Drain: 4}).window()
	if err != nil || w.startMS != 1000 || w.phase(1) != "warmup" || w.phase(2) != "measure" || w.slots() != 336 {
		t.Fatal("A1 warm-up must be labelled inside the 0–4 minute replay", w, err)
	}
	for _, bad := range []replayManifest{
		{Experiment: "A2", A2Rate: 2, Warmup: 601}, {Experiment: "A1", DBOnly: 10, Percent: 20, Warmup: 240},
		{Experiment: "A2", A2Rate: 2, Warmup: -1}, {Experiment: "A2", A2Rate: 2, Drain: -1},
	} {
		if _, err := bad.window(); err == nil {
			t.Fatal("accepted an invalid boundary", bad)
		}
	}
}

func TestReplayRejectsUnpinnedOrUnsafeInputBeforeOutput(t *testing.T) {
	for _, tc := range []string{"missing-account-file", "wrong-account-hash", "wrong-replay-hash", "empty-version", "missing-seed", "duplicate-pair", "unknown-pair", "duplicate-account", "krm-account", "small-full-seed", "unknown-key", "duplicate-key", "trailing-json"} {
		t.Run(tc, func(t *testing.T) {
			raw, err := os.ReadFile(examplePlan)
			if err != nil {
				t.Fatal(err)
			}
			var manifest map[string]any
			if err := json.Unmarshal(raw, &manifest); err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			for _, key := range []string{"accounts", "replay"} {
				ref := manifest[key].(map[string]any)
				path, err := filepath.Abs(filepath.Join(filepath.Dir(examplePlan), ref["path"].(string)))
				if err != nil {
					t.Fatal(err)
				}
				ref["path"] = path
			}
			acc := manifest["accounts"].(map[string]any)
			switch tc {
			case "missing-account-file":
				acc["path"] = filepath.Join(dir, "missing.csv")
			case "wrong-account-hash":
				acc["sha256"] = strings.Repeat("0", 64)
			case "wrong-replay-hash":
				manifest["replay"].(map[string]any)["sha256"] = strings.Repeat("0", 64)
			case "empty-version":
				manifest["seed_version"] = ""
			case "missing-seed":
				delete(manifest, "rng_seed")
			case "duplicate-pair":
				manifest["pairs"] = []string{"EURUSD", "EURUSD"}
			case "unknown-pair":
				manifest["pairs"] = []string{"USDJPY"}
			case "small-full-seed":
				manifest["scope"] = "full-seed"
			case "unknown-key":
				manifest["r_ref"] = 1000
			case "duplicate-account", "krm-account":
				b, err := os.ReadFile(acc["path"].(string))
				if err != nil {
					t.Fatal(err)
				}
				if tc == "krm-account" {
					b = bytes.Replace(b, []byte("20001,"), []byte("3,"), 1) // same partition
				} else {
					b = append(b, bytes.Split(b, []byte("\n"))[1]...)
				}
				path := filepath.Join(dir, "unsafe.csv")
				if err := os.WriteFile(path, b, 0600); err != nil {
					t.Fatal(err)
				}
				acc["path"], acc["sha256"] = path, fmt.Sprintf("%x", sha256.Sum256(b))
			}
			raw, err = json.Marshal(manifest)
			if err != nil {
				t.Fatal(err)
			}
			if tc == "trailing-json" {
				raw = append(raw, []byte("{}")...)
			}
			if tc == "duplicate-key" {
				raw = append([]byte(`{"rng_seed":314,`), raw[1:]...)
			}
			path := filepath.Join(dir, "plan.json")
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			if err := runReplayPlan([]string{"-manifest", path, "-intents"}, &out, &out); err == nil || out.Len() != 0 {
				t.Fatalf("accepted unsafe input or emitted partial plan: error=%v bytes=%d", err, out.Len())
			}
		})
	}
}

func TestReplayCanPlanACompleteNormalExportWithoutClaimingRestoration(t *testing.T) {
	raw, err := os.ReadFile(examplePlan)
	if err != nil {
		t.Fatal(err)
	}
	var m replayManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	var accounts strings.Builder
	accounts.WriteString("logical_id,account_uuid,partition\n")
	for id := 20001; id <= 25000; id++ {
		fmt.Fprintf(&accounts, "%d,01900000-0000-7000-8000-%012d,%d\n", id, id, id%6)
	}
	data := []byte(accounts.String())
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "accounts.csv"), data, 0600); err != nil {
		t.Fatal(err)
	}
	m.Scope, m.SeedVersion = "full-seed", "generated-test-only"
	m.Accounts = inputFile{Path: "accounts.csv", SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}
	m.Replay.Path, err = filepath.Abs(filepath.Join(filepath.Dir(examplePlan), m.Replay.Path))
	if err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "plan.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	s, _ := preview(t, path, "-limit", "1")
	if s.Mode != "plan-only" || s.Intents != 1 {
		t.Fatal(s)
	}
}
