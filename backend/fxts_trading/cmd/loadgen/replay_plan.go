package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/experiment"
)

const planFormat = "b04-plan-v1"

type inputFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type replayManifest struct {
	Format        string    `json:"format"`
	Scope         string    `json:"scope"`
	Experiment    string    `json:"experiment"`
	Seed          *uint64   `json:"rng_seed"`
	SeedVersion   string    `json:"seed_version"`
	Accounts      inputFile `json:"accounts"`
	Pairs         []string  `json:"pairs"`
	ReplayVersion string    `json:"replay_version"`
	Replay        inputFile `json:"replay"`
	DBOnly        int64     `json:"db_only_orders_per_second,omitempty"`
	Percent       int64     `json:"a1_percent,omitempty"`
	A2Rate        int64     `json:"a2_orders_per_second,omitempty"`
	Warmup        int64     `json:"warmup_seconds"`
	Drain         int64     `json:"drain_seconds"`
}

type planWindow struct {
	loadMS, startMS, endMS, drainEndMS int64
	num, den                           int64 // orders per second as an exact fraction
}

func (m replayManifest) window() (planWindow, error) {
	// At nanosecond resolution it is impossible to distinguish more slots.
	const maxRate = 1_000_000_000
	var w planWindow
	if m.Warmup < 0 || m.Drain < 0 || m.Drain > math.MaxInt64/int64(time.Second)-1200 {
		return w, fmt.Errorf("invalid warm-up/drain duration")
	}
	switch m.Experiment {
	case "A1":
		if m.Warmup >= 240 {
			return w, fmt.Errorf("A1 warm-up must leave measured slots in the 0–4 minute replay")
		}
		w.startMS, w.endMS = m.Warmup*1000, 240000
		if m.DBOnly < 1 || m.DBOnly > maxRate || m.A2Rate != 0 {
			return planWindow{}, fmt.Errorf("A1 needs a positive DB-only ceiling <= %d orders/s, not an A2 or broker rate", maxRate)
		}
		switch m.Percent {
		case 20:
			w.num, w.den = m.DBOnly, 5
		case 50:
			w.num, w.den = m.DBOnly, 2
		case 80:
			w.num, w.den = 4*m.DBOnly, 5
		default:
			return planWindow{}, fmt.Errorf("A1 needs exactly one a1_percent of 20, 50 or 80")
		}
	case "A2":
		if m.A2Rate < 1 || m.A2Rate > maxRate || m.DBOnly != 0 || m.Percent != 0 {
			return planWindow{}, fmt.Errorf("A2 needs its own positive rate <= %d orders/s and no A1 settings", maxRate)
		}
		if m.Warmup > 600 {
			return w, fmt.Errorf("A2 warm-up would precede replay offset zero")
		}
		w.loadMS, w.startMS, w.endMS = 600000-m.Warmup*1000, 600000, 1200000
		w.num, w.den = m.A2Rate, 1
	default:
		return planWindow{}, fmt.Errorf("expected experiment A1 or A2, got %q", m.Experiment)
	}
	w.drainEndMS = w.endMS + m.Drain*1000
	if w.slots() == w.warmupSlots() {
		return w, fmt.Errorf("no planned sends left in the measurement window")
	}
	return w, nil
}

// Slots begin at load start and are strictly before the relevant boundary.
func (w planWindow) slotsBefore(ms int64) int64 {
	return (((ms-w.loadMS)/1000)*w.num + w.den - 1) / w.den
}
func (w planWindow) slots() int64       { return w.slotsBefore(w.endMS) }
func (w planWindow) warmupSlots() int64 { return w.slotsBefore(w.startMS) }
func (w planWindow) phase(seq int64) string {
	if seq < w.warmupSlots() {
		return "warmup"
	}
	return "measure"
}

func (w planWindow) offset(seq int64) int64 {
	// Split into seconds + remainder *before* multiplying by 1e9.
	pos := seq * w.den
	return w.loadMS*int64(time.Millisecond) + (pos/w.num)*int64(time.Second) + (pos%w.num)*int64(time.Second)/w.num
}

// Read and hash the same bytes. Checking a filename/version label or reopening
// the file after checking its digest would not pin the contents we just used.
func (ref inputFile) read(base string, read func(io.Reader) error) error {
	if ref.Path == "" || len(ref.SHA256) != sha256.Size*2 {
		return fmt.Errorf("a path and SHA-256 are required")
	}
	path := ref.Path
	if !filepath.IsAbs(path) {
		path = filepath.Join(base, path)
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if err := read(io.TeeReader(f, h)); err != nil {
		return err
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != ref.SHA256 {
		return fmt.Errorf("%s: SHA-256 differs from manifest (got %s)", ref.Path, got)
	}
	return nil
}

func loadReplayPlan(path string) (replayManifest, planWindow, []uuid.UUID, error) {
	var m replayManifest
	var w planWindow
	data, err := os.ReadFile(path)
	if err != nil {
		return m, w, nil, err
	}
	// Pin one unambiguous instruction set: no duplicate or unrecognised
	// members, case-folded aliases, or trailing JSON documents.
	if err := jsonv2.Unmarshal(data, &m, jsonv2.RejectUnknownMembers(true)); err != nil {
		return m, w, nil, err
	}
	if m.Format != planFormat || (m.Scope != "fixture" && m.Scope != "full-seed") || m.Seed == nil || strings.TrimSpace(m.SeedVersion) == "" || strings.TrimSpace(m.ReplayVersion) == "" {
		return m, w, nil, fmt.Errorf("expected %s, fixture/full-seed scope, explicit rng_seed and both input versions", planFormat)
	}
	w, err = m.window()
	if err != nil {
		return m, w, nil, err
	}
	seen := map[string]bool{}
	for _, pair := range m.Pairs {
		if seen[pair] || (pair != "EURUSD" && pair != "GBPUSD" && pair != "KRMUSD") {
			return m, w, nil, fmt.Errorf("invalid or repeated replay pair %q", pair)
		}
		seen[pair] = true
	}
	if len(seen) == 0 {
		return m, w, nil, fmt.Errorf("missing normal-order pair allowlist")
	}
	base := filepath.Dir(path)
	var accounts []uuid.UUID
	if err := m.Accounts.read(base, func(r io.Reader) error {
		var err error
		accounts, err = experiment.ReadNormalAccounts(r)
		return err
	}); err != nil {
		return m, w, nil, fmt.Errorf("normal accounts: %w", err)
	}
	if m.Scope == "full-seed" && len(accounts) != 5000 {
		return m, w, nil, fmt.Errorf("full-seed requires all 5000 distinct normal accounts, got %d", len(accounts))
	}
	if err := m.Replay.read(base, func(r io.Reader) error {
		n, err := io.Copy(io.Discard, r)
		if err == nil && n == 0 {
			return fmt.Errorf("empty replay file")
		}
		return err
	}); err != nil {
		return m, w, nil, fmt.Errorf("replay: %w", err)
	}
	return m, w, accounts, nil
}

// This is the logical input, not a wire.Command or an assertion about a fill.
// In particular a CLOSE has no invented order ID; Trading's authoritative
// resolution, not this PRNG, determines which position (if any) is closed.
type replayIntent struct {
	Seq      int64  `json:"seq"`
	ReplayNS int64  `json:"replay_offset_ns"`
	Phase    string `json:"phase"`
	Account  string `json:"account_uuid"`
	Pair     string `json:"pair"`
	Side     string `json:"side"`
	Type     string `json:"intent"`
	Units    int    `json:"units"`
}

type planSummary struct {
	Mode         string         `json:"mode"`
	Input        replayManifest `json:"input"`
	LoadMS       int64          `json:"load_start_ms"`
	StartMS      int64          `json:"window_start_ms"`
	EndMS        int64          `json:"window_end_exclusive_ms"`
	DrainEndMS   int64          `json:"drain_cutoff_exclusive_ms"`
	TargetRate   float64        `json:"target_orders_per_second"`
	Scheduled    int64          `json:"scheduled_total"`
	Measured     int64          `json:"scheduled_measurement"`
	Intents      int64          `json:"generated_intents"`
	Open         int64          `json:"open_intents"`
	Close        int64          `json:"close_intents"`
	IntentSHA256 string         `json:"intent_sha256"`
}

func runReplayPlan(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("loadgen replay-plan", flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("manifest", "", "versioned input JSON (required); offline, no broker operations")
	limit := flags.Int64("limit", 0, "only generate the first N intents (default: whole window)")
	emit := flags.Bool("intents", false, "write intent JSONL to stdout and summary to stderr")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *path == "" || *limit < 0 {
		return fmt.Errorf("usage: loadgen replay-plan -manifest FILE [-limit N] [-intents]")
	}
	m, w, accounts, err := loadReplayPlan(*path)
	if err != nil {
		return err
	}
	s := planSummary{Mode: "plan-only", Input: m, LoadMS: w.loadMS, StartMS: w.startMS, EndMS: w.endMS, DrainEndMS: w.drainEndMS,
		TargetRate: float64(w.num) / float64(w.den), Scheduled: w.slots(), Measured: w.slots() - w.warmupSlots()}
	s.Intents = s.Scheduled
	if *limit > 0 {
		s.Intents = min(*limit, s.Intents)
	}
	rng := rand.New(rand.NewPCG(*m.Seed, 0))
	h := sha256.New()
	var data io.Writer = h
	summary := stdout
	if *emit {
		data = io.MultiWriter(stdout, h)
		summary = stderr
	}
	b := bufio.NewWriter(data)
	enc := json.NewEncoder(b)
	for seq := int64(0); seq < s.Intents; seq++ {
		in := replayIntent{Seq: seq, ReplayNS: w.offset(seq), Phase: w.phase(seq), Account: accounts[rng.IntN(len(accounts))].String(),
			Pair: m.Pairs[rng.IntN(len(m.Pairs))], Side: "BUY", Type: "OPEN", Units: 1000}
		if rng.IntN(2) == 1 {
			in.Side = "SELL"
		}
		if rng.IntN(100) < 30 {
			in.Type = "CLOSE"
			s.Close++
		} else {
			s.Open++
		}
		if err := enc.Encode(in); err != nil {
			return err
		}
	}
	if err := b.Flush(); err != nil {
		return err
	}
	s.IntentSHA256 = fmt.Sprintf("%x", h.Sum(nil))
	return json.NewEncoder(summary).Encode(s)
}
