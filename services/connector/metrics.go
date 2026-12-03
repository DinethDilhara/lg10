package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"
)

func (s source) metrics(w http.ResponseWriter, r *http.Request) {
	minutes, err := strconv.Atoi(r.URL.Query().Get("minutes"))
	if err != nil || (minutes != 5 && minutes != 15 && minutes != 60) {
		failure(w, 400, errors.New("minutes must be 5, 15 or 60"))
		return
	}
	end := time.Now().UTC()
	start := end.Add(-time.Duration(minutes) * time.Minute).Truncate(time.Minute)
	body := s.base([]any{map[string]any{"range": map[string]any{"ingested_at": map[string]string{"gte": utc(start), "lte": utc(end)}}}}, 0)
	delete(body, "sort")
	body["aggs"] = map[string]any{
		"activity": map[string]any{"date_histogram": map[string]any{"field": "ingested_at", "fixed_interval": "1m", "min_doc_count": 0,
			"extended_bounds": map[string]any{"min": start.UnixMilli(), "max": end.Truncate(time.Minute).UnixMilli()}}},
		"severity": map[string]any{"terms": map[string]any{"field": "severity", "size": 12, "missing": "UNKNOWN"}},
	}
	result, err := s.query(r.Context(), body)
	if err != nil {
		failure(w, 502, err)
		return
	}
	var agg struct {
		Activity struct {
			Buckets []struct {
				Key   int64 `json:"key"`
				Count int   `json:"doc_count"`
			} `json:"buckets"`
		} `json:"activity"`
		Severity struct {
			Buckets []struct {
				Key   string `json:"key"`
				Count int    `json:"doc_count"`
			} `json:"buckets"`
			Other int `json:"sum_other_doc_count"`
		} `json:"severity"`
	}
	if json.Unmarshal(result.Aggregations, &agg) != nil || len(agg.Activity.Buckets) != minutes+1 {
		failure(w, 502, errors.New("invalid log aggregation"))
		return
	}
	type bucket struct {
		Time  string `json:"time"`
		Count int    `json:"count"`
	}
	type level struct {
		Name  string `json:"name"`
		Count int    `json:"count"`
	}
	activity := make([]bucket, 0, len(agg.Activity.Buckets))
	severity := make([]level, 0, len(agg.Severity.Buckets)+1)
	total := 0
	for _, b := range agg.Activity.Buckets {
		activity = append(activity, bucket{utc(time.UnixMilli(b.Key)), b.Count})
		total += b.Count
	}
	for _, b := range agg.Severity.Buckets {
		severity = append(severity, level{b.Key, b.Count})
	}
	if agg.Severity.Other > 0 {
		severity = append(severity, level{"Other severities", agg.Severity.Other})
	}
	respond(w, 200, map[string]any{"start": utc(start), "end": utc(end), "total": total, "activity": activity, "severity": severity})
}
