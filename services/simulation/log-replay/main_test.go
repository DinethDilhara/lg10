package main

import (
	"encoding/json"
	"lgten/contracts"
	"strings"
	"testing"
)

func TestBGLLabelIsolationAndTimestamp(t *testing.T) {
	line := "APPREAD 1117869872 2005.06.04 R04-M1-N4-I:J18-U11 2005-06-04-00.24.32.432192 R04-M1-N4-I:J18-U11 RAS APP FATAL ciod: connection failed"
	e, label, err := parse(line, "bgl")
	if err != nil {
		t.Fatal(err)
	}
	if label != "APPREAD" || e.EventTime != "2005-06-04T07:24:32Z" {
		t.Fatalf("%+v label=%s", e, label)
	}
	data, _ := json.Marshal(e)
	if strings.Contains(string(data), "APPREAD") {
		t.Fatal("label leaked")
	}
	if e.Message != "ciod: connection failed" || e.Service != "APP" {
		t.Fatal(e)
	}
}
func TestFixtureAndStableIDs(t *testing.T) {
	e, _, err := parse(`{"event_time":"2020-01-01T00:00:00Z","host":"a","service":"db","severity":"ERROR","message":"disk  unavailable"}`, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	e.SchemaVersion = "1.0.0"
	e.SourceID = "demo"
	e.EventID = stableID("demo", "digest", 1)
	e.IngestedAt = "2026-11-25T00:00:00Z"
	data, _ := json.Marshal(e)
	if _, err = contracts.DecodeLog(data); err != nil {
		t.Fatal(err)
	}
	if e.Message != "disk  unavailable" {
		t.Fatal("excerpt changed")
	}
	if e.EventID != stableID("demo", "digest", 1) || e.EventID == stableID("demo", "digest", 2) || e.EventID == stableID("other", "digest", 1) {
		t.Fatal("unstable/colliding ID")
	}
}
func TestMalformedInput(t *testing.T) {
	for _, f := range []struct{ line, format string }{{"bad", "bgl"}, {`{"label":"bad"}`, "fixture"}, {`{} {}`, "fixture"}} {
		if _, _, err := parse(f.line, f.format); err == nil {
			t.Fatal(f)
		}
	}
}
