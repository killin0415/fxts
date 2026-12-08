package config

import "testing"

func TestProfileCursorNames(t *testing.T) {
	baseEnv(t)
	for k, v := range map[string]string{"FXTS_EXPERIMENT_PROFILE": "A2", "RUN_ID": "one", "FXTS_ACCOUNT_MAP": "../../../fxts_common/experiment/fixtures/smoke-accounts.csv", "FXTS_TRADING_INSTANCES": "6", "SYSTEM": "kafka", "MQ_KIND": "kafka", "KAFKA_BROKERS": "localhost:9092", "INSTANCE_ID": "i"} {
		t.Setenv(k, v)
	}
	if err := Load(); err != nil {
		t.Fatal(err)
	}
	if GroupQuotes != "b03-A2.one.trading.quotes.i" || GroupOrders != "b03-A2.one.trading.orders" || GroupAccount != "b03-A2.one.trading.accounts" {
		t.Fatal("unscoped group", GroupQuotes)
	}
}
