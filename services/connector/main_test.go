package main

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/segmentio/kafka-go"
	"lgten/contracts"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type fakeWriter struct {
	fail    bool
	keys    []string
	batches []int
}

func (w *fakeWriter) WriteMessages(_ context.Context, m ...kafka.Message) error {
	if w.fail {
		return errors.New("offline")
	}
	w.batches = append(w.batches, len(m))
	for _, v := range m {
		w.keys = append(w.keys, string(v.Key))
	}
	return nil
}
func logEvent(t *testing.T, id string) contracts.Log {
	t.Helper()
	b, e := os.ReadFile("../../packages/contracts/examples/log.json")
	if e != nil {
		t.Fatal(e)
	}
	v, e := contracts.DecodeLog(b)
	if e != nil {
		t.Fatal(e)
	}
	v.EventID = id
	return v
}
func testSource(t *testing.T, rows *[]contracts.Log) source {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/allowed-logs/_search" {
			t.Error("escaped configured index")
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(mustJSON(body)), `"source_id":"fixture"`) {
			t.Error("missing source restriction")
		}
		after := ""
		if v, ok := body["search_after"].([]any); ok {
			after = v[1].(string)
		}
		limit := int(body["size"].(float64))
		hits := []any{}
		for _, e := range *rows {
			if e.EventID <= after {
				continue
			}
			hits = append(hits, map[string]any{"_id": e.EventID, "_index": "allowed-logs", "_source": e, "sort": []any{1764028800000, e.EventID}})
			if len(hits) == limit {
				break
			}
		}
		json.NewEncoder(w).Encode(map[string]any{"hits": map[string]any{"hits": hits}})
	}))
	t.Cleanup(server.Close)
	return source{Endpoint: server.URL, Index: "allowed-logs", SourceID: "fixture", Client: server.Client()}
}
func mustJSON(v any) []byte { b, _ := json.Marshal(v); return b }
func TestPollingPublicationCheckpointAndRestart(t *testing.T) {
	rows := []contracts.Log{logEvent(t, "a"), logEvent(t, "b")}
	s := testSource(t, &rows)
	path := filepath.Join(t.TempDir(), "checkpoint.json")
	state, err := loadCheckpoint(path, "config")
	if err != nil {
		t.Fatal(err)
	}
	writer := &fakeWriter{fail: true}
	p := poller{s, writer, state, path, time.Minute, 1, saveCheckpoint}
	upper := time.Date(2026, 11, 25, 0, 0, 10, 0, time.UTC)
	if _, err = p.poll(context.Background(), upper); err == nil {
		t.Fatal("expected publication failure")
	}
	if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("checkpoint advanced before Kafka ack")
	}
	writer.fail = false
	if n, err := p.poll(context.Background(), upper); err != nil || n != 2 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	state, err = loadCheckpoint(path, "config")
	if err != nil {
		t.Fatal(err)
	}
	p.state = state
	if n, err := p.poll(context.Background(), upper); err != nil || n != 0 {
		t.Fatalf("repeated emission n=%d err=%v", n, err)
	}
	// An event arriving after the checkpoint, but inside the overlap, is emitted.
	rows = append(rows, logEvent(t, "c"))
	if n, err := p.poll(context.Background(), upper); err != nil || n != 1 {
		t.Fatalf("late event n=%d err=%v", n, err)
	}
	if strings.Join(writer.keys, ",") != "a,b,c" {
		t.Fatal(writer.keys)
	}
	if _, err = loadCheckpoint(path, "different-source"); err == nil {
		t.Fatal("reused checkpoint for another source")
	}
}
func TestFailedCheckpointDoesNotSuppressRetry(t *testing.T) {
	rows := []contracts.Log{logEvent(t, "a")}
	s := testSource(t, &rows)
	path := filepath.Join(t.TempDir(), "state.json")
	state, _ := loadCheckpoint(path, "config")
	writer := &fakeWriter{}
	p := poller{s, writer, state, path, time.Minute, 200, func(string, checkpoint) error { return errors.New("disk full") }}
	upper := time.Date(2026, 11, 25, 0, 0, 10, 0, time.UTC)
	if _, err := p.poll(context.Background(), upper); err == nil {
		t.Fatal("expected persistence error")
	}
	if len(p.state.Seen) != 0 {
		t.Fatal("failed checkpoint mutated memory")
	}
	p.save = saveCheckpoint
	if n, err := p.poll(context.Background(), upper); err != nil || n != 1 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if len(writer.keys) != 2 {
		t.Fatal("crash window must be at least once")
	}
}
func TestBoundedEvidenceAPI(t *testing.T) {
	rows := []contracts.Log{logEvent(t, "a")}
	s := testSource(t, &rows)
	handler := handlers(s, &health{})
	cases := []struct {
		method, path, body string
		code               int
	}{
		{"GET", "/evidence/search?start=2020-01-01T00:00:00Z&end=2020-01-01T01:00:00Z&host=db-01", "", 200},
		{"GET", "/evidence/search?start=2020-01-01T00:00:00Z&end=2020-01-03T00:00:00Z", "", 400},
		{"GET", "/evidence/search?index=secret", "", 400},
		{"POST", "/evidence/ids", `{"ids":[]}`, 400},
		{"POST", "/evidence/ids", `{"ids":["a"],"query":{"match_all":{}}}`, 400},
		{"POST", "/evidence/ids", `{"ids":["a","missing"]}`, 200},
	}
	for _, c := range cases {
		r := httptest.NewRequest(c.method, c.path, strings.NewReader(c.body))
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != c.code {
			t.Fatalf("%s got %d: %s", c.path, w.Code, w.Body.String())
		}
		if c.code == 200 && !strings.Contains(w.Body.String(), "Database listener unavailable") {
			t.Fatal("exact excerpt missing")
		}
	}
}
func TestSourceValidationAndPartialResults(t *testing.T) {
	for _, endpoint := range []string{"file:///tmp/private", "http://user:secret@host", "http://host/?query=x"} {
		s := source{Endpoint: endpoint, Index: "logs", SourceID: "demo"}
		if s.validate() == nil {
			t.Fatal(endpoint)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"timed_out":true,"hits":{"hits":[]}}`)) }))
	defer server.Close()
	s := source{Endpoint: server.URL, Index: "logs", SourceID: "demo", Client: server.Client()}
	if _, err := s.search(context.Background(), s.base(nil, 1)); err == nil {
		t.Fatal("partial response accepted")
	}
}

func TestPollPublishesAndCheckpointsWholePage(t *testing.T) {
	rows := []contracts.Log{logEvent(t, "a"), logEvent(t, "b")}
	s := testSource(t, &rows)
	path := filepath.Join(t.TempDir(), "state.json")
	state, err := loadCheckpoint(path, "config")
	if err != nil {
		t.Fatal(err)
	}
	writer := &fakeWriter{}
	p := poller{s, writer, state, path, time.Minute, 200, saveCheckpoint}
	upper := time.Date(2026, 11, 25, 0, 0, 10, 0, time.UTC)
	if count, err := p.poll(context.Background(), upper); err != nil || count != 2 {
		t.Fatalf("published=%d err=%v", count, err)
	}
	if len(writer.batches) != 1 || writer.batches[0] != 2 {
		t.Fatalf("expected one page publication, got %v", writer.batches)
	}
	saved, err := loadCheckpoint(path, "config")
	if err != nil || len(saved.Seen) != 2 {
		t.Fatalf("page checkpoint did not retain both event IDs: %v", err)
	}
}
