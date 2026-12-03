package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"lgten/contracts"
)

func env(k, v string) string {
	if s := os.Getenv(k); s != "" {
		return s
	}
	return v
}

type indexer struct {
	endpoint, index string
	client          *http.Client
}

func normalize(raw []byte) (contracts.Log, []byte, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return contracts.Log{}, nil, err
	}
	delete(m, "fluent_bit_time")
	data, err := json.Marshal(m)
	if err != nil {
		return contracts.Log{}, nil, err
	}
	e, err := contracts.DecodeLog(data)
	return e, data, err
}

type bulkError struct {
	transient bool
	status    int
}

func (e bulkError) Error() string {
	return fmt.Sprintf("bulk indexing failed status=%d transient=%t", e.status, e.transient)
}
func transient(status int) bool { return status == 429 || status >= 500 }

func (x indexer) bulk(ctx context.Context, e contracts.Log, data []byte) error {
	meta, _ := json.Marshal(map[string]any{"create": map[string]string{"_index": x.index, "_id": e.EventID}})
	// Immutable first-write-wins documents preserve original ingestion time on retries/replays.
	body := append(append(append(meta, '\n'), data...), '\n')
	req, err := http.NewRequestWithContext(ctx, "POST", x.endpoint+"/_bulk", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	resp, err := x.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return bulkError{transient(resp.StatusCode), resp.StatusCode}
	}
	var result struct {
		Items []map[string]struct {
			Status int `json:"status"`
		} `json:"items"`
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&result); err != nil {
		return err
	}
	if len(result.Items) != 1 {
		return errors.New("bulk response item count mismatch")
	}
	item, ok := result.Items[0]["create"]
	if !ok {
		return errors.New("bulk response missing create result")
	}
	if item.Status == 201 || item.Status == 409 {
		return nil
	}
	return bulkError{transient(item.Status), item.Status}
}

func run(ctx context.Context) error {
	endpoint := strings.TrimRight(env("OPENSEARCH_URL", "http://opensearch:9200"), "/")
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return errors.New("invalid OPENSEARCH_URL")
	}
	index := env("OPENSEARCH_INDEX", "lg-ten-logs-v1")
	if !regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`).MatchString(index) {
		return errors.New("invalid OPENSEARCH_INDEX")
	}
	x := indexer{endpoint, index, &http.Client{Timeout: 10 * time.Second}}
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: strings.Split(env("KAFKA_BROKERS", "kafka:9092"), ","), Topic: "simulation.logs.raw.v1", GroupID: env("KAFKA_GROUP_ID", "simulation-indexer-v1"), MinBytes: 1, MaxBytes: 2 << 20, CommitInterval: 0, StartOffset: kafka.FirstOffset})
	defer r.Close()
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			return err
		}
		e, data, err := normalize(m.Value)
		if err != nil {
			return fmt.Errorf("invalid event partition=%d offset=%d; offset NOT committed", m.Partition, m.Offset)
		}
		for attempt := 0; ; attempt++ {
			err = x.bulk(ctx, e, data)
			if err == nil {
				break
			}
			var permanent bulkError
			if errors.As(err, &permanent) && !permanent.transient {
				return fmt.Errorf("partition=%d offset=%d NOT committed: %w", m.Partition, m.Offset, err)
			}
			log.Printf("index retry partition=%d offset=%d attempt=%d error=%v", m.Partition, m.Offset, attempt+1, err)
			timer := time.NewTimer(min(time.Duration(attempt+1)*time.Second, 30*time.Second))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		if err = r.CommitMessages(ctx, m); err != nil {
			return err
		}
		log.Printf("indexed event_id=%s partition=%d offset=%d", e.EventID, m.Partition, m.Offset)
	}
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Print(err)
		os.Exit(1)
	}
}
