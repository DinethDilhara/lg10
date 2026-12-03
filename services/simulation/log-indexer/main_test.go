package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func sample(t *testing.T) []byte {
	t.Helper()
	b, e := os.ReadFile("../../../packages/contracts/examples/log.json")
	if e != nil {
		t.Fatal(e)
	}
	return b
}
func TestNormalize(t *testing.T) {
	var m map[string]any
	json.Unmarshal(sample(t), &m)
	m["fluent_bit_time"] = 42
	b, _ := json.Marshal(m)
	_, clean, err := normalize(b)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(clean), "fluent_bit_time") {
		t.Fatal("transport metadata retained")
	}
	m["label"] = "bad"
	b, _ = json.Marshal(m)
	if _, _, err = normalize(b); err == nil {
		t.Fatal("accepted label")
	}
}
func TestBulkPerItemAndDuplicate(t *testing.T) {
	for _, status := range []int{201, 409, 429, 400, 503} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			e, data, err := normalize(sample(t))
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if !strings.Contains(string(body), `"create"`) || !strings.Contains(string(body), e.EventID) {
					t.Error("missing stable create ID")
				}
				json.NewEncoder(w).Encode(map[string]any{"items": []any{map[string]any{"create": map[string]int{"status": status}}}})
			}))
			defer server.Close()
			x := indexer{server.URL, "test", server.Client()}
			err = x.bulk(context.Background(), e, data)
			if (err == nil) != (status == 201 || status == 409) {
				t.Fatalf("status=%d err=%v", status, err)
			}
		})
	}
}
