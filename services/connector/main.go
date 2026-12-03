package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/segmentio/kafka-go"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

func env(k, v string) string {
	if s := os.Getenv(k); s != "" {
		return s
	}
	return v
}

type health struct {
	mu          sync.RWMutex
	LastSuccess time.Time
	LastError   string
	Published   int
}

func respond(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
func failure(w http.ResponseWriter, code int, err error) {
	respond(w, code, map[string]string{"error": err.Error()})
}
func handlers(s source, h *health) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		h.mu.RLock()
		defer h.mu.RUnlock()
		code := 200
		if h.LastSuccess.IsZero() || time.Since(h.LastSuccess) > 30*time.Second || h.LastError != "" {
			code = 503
		}
		respond(w, code, map[string]any{"source_id": s.SourceID, "healthy": code == 200, "last_success": h.LastSuccess, "last_error": h.LastError, "published_since_start": h.Published})
	})
	mux.HandleFunc("POST /connection/test", func(w http.ResponseWriter, r *http.Request) {
		if err := s.test(r.Context()); err != nil {
			failure(w, 502, err)
			return
		}
		respond(w, 200, map[string]any{"connected": true, "source_id": s.SourceID, "index": s.Index})
	})
	mux.HandleFunc("POST /evidence/ids", func(w http.ResponseWriter, r *http.Request) {
		var q struct {
			IDs []string `json:"ids"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32768))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&q); err != nil {
			failure(w, 400, errors.New("invalid IDs request"))
			return
		}
		if err := dec.Decode(new(any)); err != io.EOF {
			failure(w, 400, errors.New("unexpected trailing JSON"))
			return
		}
		if len(q.IDs) < 1 || len(q.IDs) > 100 {
			failure(w, 400, errors.New("provide 1 to 100 IDs"))
			return
		}
		for _, id := range q.IDs {
			if len(id) == 0 || len(id) > 256 {
				failure(w, 400, errors.New("invalid event ID"))
				return
			}
		}
		rows, err := s.evidence(r.Context(), []any{map[string]any{"terms": map[string]any{"event_id": q.IDs}}}, 100)
		if err != nil {
			failure(w, 502, err)
			return
		}
		found := map[string]bool{}
		for _, e := range rows {
			found[e.EventID] = true
		}
		missing := []string{}
		for _, id := range q.IDs {
			if !found[id] {
				missing = append(missing, id)
			}
		}
		respond(w, 200, map[string]any{"evidence": rows, "missing_ids": missing})
	})
	mux.HandleFunc("GET /evidence/search", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		for k, v := range q {
			if len(v) != 1 || (k != "start" && k != "end" && k != "host" && k != "service" && k != "limit") {
				failure(w, 400, errors.New("unsupported or repeated query parameter"))
				return
			}
		}
		start, e1 := time.Parse(time.RFC3339Nano, q.Get("start"))
		end, e2 := time.Parse(time.RFC3339Nano, q.Get("end"))
		if e1 != nil || e2 != nil || end.Before(start) || end.Sub(start) > 24*time.Hour || !strings.HasSuffix(q.Get("start"), "Z") || !strings.HasSuffix(q.Get("end"), "Z") {
			failure(w, 400, errors.New("start/end must be UTC timestamps spanning at most 24 hours"))
			return
		}
		limit := 100
		if q.Get("limit") != "" {
			var err error
			limit, err = strconv.Atoi(q.Get("limit"))
			if err != nil || limit < 1 || limit > 200 {
				failure(w, 400, errors.New("limit must be 1 to 200"))
				return
			}
		}
		filters := []any{map[string]any{"range": map[string]any{"event_time": map[string]string{"gte": utc(start), "lte": utc(end)}}}}
		for _, field := range []string{"host", "service"} {
			v := q.Get(field)
			if len(v) > 256 {
				failure(w, 400, errors.New("filter too long"))
				return
			}
			if v != "" {
				filters = append(filters, map[string]any{"term": map[string]string{field: v}})
			}
		}
		rows, err := s.evidence(r.Context(), filters, limit)
		if err != nil {
			failure(w, 502, err)
			return
		}
		respond(w, 200, map[string]any{"evidence": rows, "limit": limit, "possibly_truncated": len(rows) == limit})
	})
	return mux
}
func run(ctx context.Context) error {
	s := source{Endpoint: env("SOURCE_OPENSEARCH_URL", "http://opensearch:9200"), Index: env("SOURCE_INDEX", "lg-ten-logs-v1"), SourceID: env("SOURCE_ID", "demo"), Username: os.Getenv("SOURCE_USERNAME"), Password: os.Getenv("SOURCE_PASSWORD"), Client: &http.Client{Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if err := s.validate(); err != nil {
		return err
	}
	overlap, err := time.ParseDuration(env("POLL_OVERLAP", "30s"))
	if err != nil || overlap < time.Second || overlap > time.Hour {
		return errors.New("POLL_OVERLAP must be 1s to 1h")
	}
	path := env("CHECKPOINT_PATH", "/state/checkpoint.json")
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return errors.New("checkpoint already in use by another connector")
	}
	cfg := configOf(s)
	if data, readErr := os.ReadFile(path + ".source.json"); readErr == nil {
		if err = json.Unmarshal(data, &cfg); err != nil {
			return errors.New("invalid saved configuration")
		}
		s, err = cfg.source(s.Client, s.SourceID)
		if err != nil {
			return err
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return readErr
	}
	checkpointPath := path + "." + fingerprint(s)
	state, err := loadCheckpoint(checkpointPath, fingerprint(s))
	if err != nil {
		return err
	}
	// Import the original checkpoint once without resetting delivery progress.
	if _, statErr := os.Stat(checkpointPath); errors.Is(statErr, os.ErrNotExist) {
		if legacy, legacyErr := loadCheckpoint(path, fingerprint(s)); legacyErr == nil {
			state = legacy
		} else if !errors.Is(legacyErr, errCheckpointConfiguration) {
			return legacyErr
		}
		if err = saveCheckpoint(checkpointPath, state); err != nil {
			return err
		}
	}
	writer := &kafka.Writer{Addr: kafka.TCP(strings.Split(env("KAFKA_BROKERS", "kafka:9092"), ",")...), Topic: "framework.logs.v1", Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, WriteTimeout: 10 * time.Second, BatchTimeout: 10 * time.Millisecond}
	defer writer.Close()
	p := poller{s, writer, state, checkpointPath, overlap, 200, saveCheckpoint}
	health := &health{}
	manager := &manager{active: s, config: cfg, p: &p, health: health, basePath: path}
	srv := &http.Server{Addr: env("HTTP_ADDR", ":8081"), Handler: http.HandlerFunc(manager.serve), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 45 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384}
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- srv.ListenAndServe() }()
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		pollCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
		manager.pollMu.Lock()
		n, err := p.poll(pollCtx, time.Now().UTC().Add(-2*time.Second))
		cancel()
		health.mu.Lock()
		health.Published += n
		if err != nil {
			health.LastError = err.Error()
			log.Printf("poll error: %v", err)
		} else {
			health.LastSuccess = time.Now().UTC()
			health.LastError = ""
			if n > 0 {
				log.Printf("published=%d source_id=%s", n, p.source.SourceID)
			}
		}
		health.mu.Unlock()
		manager.pollMu.Unlock()
		select {
		case <-ctx.Done():
			return nil
		case err := <-serverErrors:
			return fmt.Errorf("HTTP server: %w", err)
		case <-ticker.C:
		}
	}
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
