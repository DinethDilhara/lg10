package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"lgten/contracts"
)

type source struct {
	Endpoint, Index, SourceID, Username, Password string
	Client                                        *http.Client
}
type hit struct {
	Index string          `json:"_index"`
	ID    string          `json:"_id"`
	Raw   json.RawMessage `json:"_source"`
	Sort  []any           `json:"sort"`
}
type evidence struct {
	SourceID  string        `json:"source_id"`
	Index     string        `json:"index"`
	EventID   string        `json:"event_id"`
	Timestamp string        `json:"timestamp"`
	Excerpt   string        `json:"excerpt"`
	Log       contracts.Log `json:"log"`
}

func (s source) validate() error {
	u, err := url.Parse(s.Endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return errors.New("source endpoint must be http(s) origin without embedded credentials")
	}
	if !regexp.MustCompile(`^[a-z0-9][a-z0-9._*-]*$`).MatchString(s.Index) || strings.HasPrefix(s.Index, ".") {
		return errors.New("invalid configured index pattern")
	}
	if !regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$`).MatchString(s.SourceID) {
		return errors.New("invalid source ID")
	}
	return nil
}

type searchResponse struct {
	TimedOut bool `json:"timed_out"`
	Shards   struct {
		Failed int `json:"failed"`
	} `json:"_shards"`
	Hits struct {
		Hits []hit `json:"hits"`
	} `json:"hits"`
	Aggregations json.RawMessage `json:"aggregations"`
}

func (s source) search(ctx context.Context, body map[string]any) ([]hit, error) {
	response, err := s.query(ctx, body)
	return response.Hits.Hits, err
}
func (s source) query(ctx context.Context, body map[string]any) (searchResponse, error) {
	var response searchResponse
	data, err := json.Marshal(body)
	if err != nil {
		return response, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(s.Endpoint, "/")+"/"+s.Index+"/_search", bytes.NewReader(data))
	if err != nil {
		return response, errors.New("invalid source request")
	}
	req.Header.Set("Content-Type", "application/json")
	if s.Username != "" || s.Password != "" {
		req.SetBasicAuth(s.Username, s.Password)
	}
	res, err := s.Client.Do(req)
	if err != nil {
		return response, errors.New("source request failed (connection or timeout)")
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return response, fmt.Errorf("source search HTTP %d", res.StatusCode)
	}

	if err = json.NewDecoder(io.LimitReader(res.Body, 32<<20)).Decode(&response); err != nil {
		return response, errors.New("invalid/oversized source response")
	}
	if response.TimedOut || response.Shards.Failed > 0 {
		return response, errors.New("source returned partial search results")
	}
	return response, nil
}
func (s source) base(filters []any, limit int) map[string]any {
	filters = append(filters, map[string]any{"term": map[string]string{"source_id": s.SourceID}})
	return map[string]any{"size": limit, "timeout": "5s", "track_total_hits": false, "query": map[string]any{"bool": map[string]any{"filter": filters}}, "sort": []any{map[string]string{"ingested_at": "asc"}, map[string]string{"event_id": "asc"}}}
}
func (s source) decode(h hit) (contracts.Log, error) {
	e, err := contracts.DecodeLog(h.Raw)
	if err != nil {
		return e, errors.New("source record violates log contract")
	}
	if e.SourceID != s.SourceID || e.EventID != h.ID {
		return e, errors.New("source record identity mismatch")
	}
	return e, nil
}
func (s source) evidence(ctx context.Context, filters []any, limit int) ([]evidence, error) {
	hits, err := s.search(ctx, s.base(filters, limit))
	if err != nil {
		return nil, err
	}
	rows := make([]evidence, 0, len(hits))
	for _, h := range hits {
		e, err := s.decode(h)
		if err != nil {
			return nil, err
		}
		rows = append(rows, evidence{e.SourceID, h.Index, e.EventID, e.EventTime, e.Message, e})
	}
	return rows, nil
}
func (s source) test(ctx context.Context) error {
	// Sorting on both fields tests mapping compatibility even for an empty index.
	hits, err := s.search(ctx, s.base(nil, 1))
	if err != nil {
		return err
	}
	for _, h := range hits {
		if _, err = s.decode(h); err != nil {
			return err
		}
	}
	return nil
}
func utc(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
