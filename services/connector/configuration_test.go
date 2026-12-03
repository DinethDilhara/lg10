package main

import (
	"encoding/json"
	"lgten/contracts"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConfigurationPersistsWithoutResettingCheckpoint(t *testing.T) {
	rows := []contracts.Log{logEvent(t, "a")}
	s := testSource(t, &rows)
	base := filepath.Join(t.TempDir(), "checkpoint.json")
	state, _ := loadCheckpoint(base+"."+fingerprint(s), fingerprint(s))
	state.Through = time.Now().UTC()
	state.Seen["a"] = state.Through
	if err := saveCheckpoint(base+"."+fingerprint(s), state); err != nil {
		t.Fatal(err)
	}
	p := poller{source: s, state: state, path: base + "." + fingerprint(s)}
	m := manager{active: s, config: configOf(s), p: &p, health: &health{}, basePath: base}
	request := httptest.NewRequest("PUT", "/configuration", strings.NewReader(string(mustJSON(configOf(s)))))
	response := httptest.NewRecorder()
	m.serve(response, request)
	if response.Code != 200 {
		t.Fatal(response.Code, response.Body.String())
	}
	if !p.state.Through.Equal(state.Through) || len(p.state.Seen) != 1 {
		t.Fatal("checkpoint reset")
	}
	data, err := os.ReadFile(base + ".source.json")
	if err != nil {
		t.Fatal(err)
	}
	var cfg configuration
	if json.Unmarshal(data, &cfg) != nil || cfg.Endpoint != s.Endpoint {
		t.Fatal("config not persisted")
	}
	if strings.Contains(string(data), "password") {
		t.Fatal("secret persisted")
	}
	// Test does not apply a different configuration.
	next := cfg
	next.Index = s.Index
	response = httptest.NewRecorder()
	m.serve(response, httptest.NewRequest("POST", "/configuration/test", strings.NewReader(string(mustJSON(next)))))

	if m.active.Index != s.Index {
		t.Fatal("test mutated source")
	}
}

func TestConfigurationRejectsInvalidOrUnknownCredentials(t *testing.T) {
	s := source{SourceID: "demo", Endpoint: "http://opensearch:9200", Index: "logs"}
	ref := "OPENAI_API_KEY"
	c := configOf(s)
	c.CredentialsRef = &ref
	if _, err := c.source(http.DefaultClient, "demo"); err == nil {
		t.Fatal("accepted arbitrary secret reference")
	}
	c.CredentialsRef = nil
	c.Endpoint = "http://example.invalid:9200"
	if _, err := c.source(http.DefaultClient, "demo"); err == nil {
		t.Fatal("accepted unapproved host")
	}
	c.Endpoint = "http://user:secret@opensearch:9200"
	if _, err := c.source(http.DefaultClient, "demo"); err == nil {
		t.Fatal("accepted embedded credentials")
	}
}

func TestRecentLogsPagination(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		if !strings.Contains(string(mustJSON(body["sort"])), `"desc"`) {
			t.Error("not recent first")
		}
		ids := []string{"b", "a"}
		if _, ok := body["search_after"]; ok {
			ids = []string{"a"}
		}
		hits := []any{}
		for _, id := range ids {
			e := logEvent(t, id)
			hits = append(hits, map[string]any{"_id": id, "_index": "logs", "_source": e, "sort": []any{1764028800000, id}})
		}
		json.NewEncoder(w).Encode(map[string]any{"hits": map[string]any{"hits": hits}})
	}))
	defer server.Close()
	s := source{Endpoint: server.URL, Index: "logs", SourceID: "fixture", Client: server.Client()}
	w := httptest.NewRecorder()
	s.recent(w, httptest.NewRequest("GET", "/logs?limit=1", nil))
	var page struct {
		Items []evidence `json:"items"`
		Next  *string    `json:"next_cursor"`
	}
	if json.Unmarshal(w.Body.Bytes(), &page) != nil || page.Next == nil || page.Items[0].EventID != "b" {
		t.Fatal(w.Body.String())
	}
	w = httptest.NewRecorder()
	s.recent(w, httptest.NewRequest("GET", "/logs?limit=1&cursor="+*page.Next, nil))
	if json.Unmarshal(w.Body.Bytes(), &page) != nil || page.Next != nil || page.Items[0].EventID != "a" {
		t.Fatal(w.Body.String())
	}
	w = httptest.NewRecorder()
	s.recent(w, httptest.NewRequest("GET", "/logs?cursor=garbage", nil))
	if w.Code != 400 {
		t.Fatal("invalid cursor accepted")
	}
}
