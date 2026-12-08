package main

import (
	"flag"
	"os"
	"strings"
	"testing"
)

func TestProfileRefusesToMintAnUnmappedBinding(t *testing.T) {
	oldFlags, args := flag.CommandLine, os.Args
	flag.CommandLine = flag.NewFlagSet("accountctl", flag.ContinueOnError)
	os.Args = []string{"accountctl"}
	t.Cleanup(func() { flag.CommandLine = oldFlags; os.Args = args })
	for k, v := range map[string]string{
		"FXTS_EXPERIMENT_PROFILE": "A1", "RUN_ID": "dry", "FXTS_ACCOUNT_MAP": "../../../fxts_common/experiment/fixtures/smoke-accounts.csv",
		"FXTS_TRADING_INSTANCES": "6", "SYSTEM": "kafka", "MQ_KIND": "kafka", "KAFKA_BROKERS": "localhost:1",
		"JWT_KEY": strings.Repeat("1", 64), "JWT_REFRESH_KEY": strings.Repeat("2", 64),
		"DATABASE_URL": "postgres://localhost:1/gw", "TRADING_DATABASE_URL": "postgres://localhost:1/trading"} {
		t.Setenv(k, v)
	}
	if err := run(); err == nil || !strings.Contains(err.Error(), "use loadgen") {
		t.Fatal("should refuse before DB access", err)
	}
}
