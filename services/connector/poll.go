package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/segmentio/kafka-go"
	"time"
)

type publisher interface {
	WriteMessages(context.Context, ...kafka.Message) error
}
type poller struct {
	source   source
	writer   publisher
	state    checkpoint
	path     string
	overlap  time.Duration
	pageSize int
	save     func(string, checkpoint) error
}

func (p *poller) poll(ctx context.Context, upper time.Time) (int, error) {
	upper = upper.Truncate(time.Millisecond)
	lower := p.state.Through.Add(-p.overlap)
	if upper.Before(lower) {
		return 0, errors.New("clock moved behind checkpoint")
	}
	filter := []any{map[string]any{"range": map[string]any{"ingested_at": map[string]string{"gte": utc(lower), "lte": utc(upper)}}}}
	body := p.source.base(filter, p.pageSize)
	published := 0
	// Bound a sweep. Progress is persisted per acknowledged page; another sweep
	// resumes with overlap. No checkpoint advances on failed publication.
	for page := 0; page < 1000; page++ {
		hits, err := p.source.search(ctx, body)
		if err != nil {
			return published, err
		}
		next := p.state
		next.Seen = make(map[string]time.Time, len(p.state.Seen)+len(hits))
		for key, value := range p.state.Seen {
			next.Seen[key] = value
		}
		messages := make([]kafka.Message, 0, len(hits))
		for _, h := range hits {
			e, err := p.source.decode(h)
			if err != nil {
				return published, err
			}
			if _, ok := next.Seen[e.EventID]; ok {
				continue
			}
			stamp, err := time.Parse(time.RFC3339Nano, e.IngestedAt)
			if err != nil {
				return published, err
			}
			stamp = stamp.Truncate(time.Millisecond)
			if len(next.Seen) >= 100000 {
				return published, errors.New("dedup window capacity reached; reduce replay rate or overlap")
			}
			value, err := json.Marshal(e)
			if err != nil {
				return published, err
			}
			messages = append(messages, kafka.Message{Key: []byte(e.EventID), Value: value})
			next.Seen[e.EventID] = stamp
			if stamp.After(next.Through) || (stamp.Equal(next.Through) && e.EventID > next.EventID) {
				next.Through = stamp
				next.EventID = e.EventID
			}
		}
		if len(messages) > 0 {
			if err := p.writer.WriteMessages(ctx, messages...); err != nil {
				return published, fmt.Errorf("Kafka publication failed; page checkpoint not advanced: %w", err)
			}
			next.prune(p.overlap)
			if err := p.save(p.path, next); err != nil {
				return published, fmt.Errorf("checkpoint persistence failed: %w", err)
			}
			p.state = next
			published += len(messages)
		}
		if len(hits) < p.pageSize {
			next := p.state
			// Mark a completed search horizon, including empty periods, to bound overlap.
			if upper.After(next.Through) {
				next.Through = upper
				next.EventID = ""
			}
			// Copy before pruning to preserve in-memory state if saving fails.
			next.Seen = make(map[string]time.Time, len(p.state.Seen))
			for k, v := range p.state.Seen {
				next.Seen[k] = v
			}
			next.prune(p.overlap)
			if err := p.save(p.path, next); err != nil {
				return published, err
			}
			p.state = next
			return published, nil
		}
		cursor := hits[len(hits)-1].Sort
		if len(cursor) != 2 {
			return published, errors.New("source omitted deterministic sort cursor")
		}
		body["search_after"] = cursor
	}
	return published, errors.New("sweep page limit reached; partial progress persisted")
}
