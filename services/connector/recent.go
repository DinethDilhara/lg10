package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"
)

type logCursor struct {
	Configuration string `json:"configuration"`
	Sort          []any  `json:"sort"`
}

func (s source) recent(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	for k, v := range q {
		if len(v) != 1 || (k != "limit" && k != "cursor") {
			failure(w, 400, errors.New("unsupported query parameter"))
			return
		}
	}
	limit := 50
	if q.Get("limit") != "" {
		n, e := strconv.Atoi(q.Get("limit"))
		if e != nil || n < 1 || n > 200 {
			failure(w, 400, errors.New("limit must be 1..200"))
			return
		}
		limit = n
	}
	body := s.base(nil, limit+1)
	body["sort"] = []any{map[string]string{"ingested_at": "desc"}, map[string]string{"event_id": "desc"}}
	if token := q.Get("cursor"); token != "" {
		var c logCursor
		data, err := base64.RawURLEncoding.DecodeString(token)
		if len(token) > 2048 || err != nil || json.Unmarshal(data, &c) != nil || c.Configuration != fingerprint(s) || len(c.Sort) != 2 {
			failure(w, 400, errors.New("invalid or stale cursor"))
			return
		}
		// OpenSearch date sort values are epoch milliseconds; event IDs are bounded strings.
		stamp, ok := c.Sort[0].(float64)
		id, ok2 := c.Sort[1].(string)
		if !ok || !ok2 || stamp < 0 || stamp > float64(time.Now().AddDate(10, 0, 0).UnixMilli()) || len(id) == 0 || len(id) > 256 {
			failure(w, 400, errors.New("invalid cursor values"))
			return
		}
		body["search_after"] = c.Sort
	}
	hits, err := s.search(r.Context(), body)
	if err != nil {
		failure(w, 502, err)
		return
	}
	more := len(hits) > limit
	if more {
		hits = hits[:limit]
	}
	rows := make([]evidence, 0, len(hits))
	for _, h := range hits {
		e, err := s.decode(h)
		if err != nil {
			failure(w, 502, err)
			return
		}
		rows = append(rows, evidence{e.SourceID, h.Index, e.EventID, e.EventTime, e.Message, e})
	}
	var next *string
	if more {
		data, err := json.Marshal(logCursor{fingerprint(s), hits[len(hits)-1].Sort})
		if err != nil {
			failure(w, 502, errors.New("invalid sort cursor"))
			return
		}
		token := base64.RawURLEncoding.EncodeToString(data)
		next = &token
	}
	respond(w, 200, map[string]any{"items": rows, "next_cursor": next})
}
