package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type configuration struct {
	SourceID       string  `json:"source_id"`
	Endpoint       string  `json:"endpoint"`
	Index          string  `json:"index_pattern"`
	CredentialsRef *string `json:"credentials_env_ref"`
}

func configOf(s source) configuration {
	var ref *string
	if s.Username != "" || s.Password != "" {
		v := "SOURCE"
		ref = &v
	}
	return configuration{s.SourceID, s.Endpoint, s.Index, ref}
}
func (c configuration) source(client *http.Client, sourceID string) (source, error) {
	s := source{Endpoint: c.Endpoint, Index: c.Index, SourceID: c.SourceID, Client: client}
	if c.SourceID != sourceID {
		return s, errors.New("only the configured source ID is supported")
	}
	if len(c.Endpoint) > 2048 || len(c.Index) > 256 {
		return s, errors.New("configuration too long")
	}
	if err := s.validate(); err != nil {
		return s, err
	}
	u, _ := url.Parse(c.Endpoint)
	allowed := strings.Split(env("SOURCE_ALLOWED_HOSTS", "opensearch,localhost,127.0.0.1"), ",")
	found := false
	for _, host := range allowed {
		if strings.EqualFold(strings.TrimSpace(host), u.Hostname()) {
			found = true
		}
	}
	if !found {
		return s, errors.New("source host is not in SOURCE_ALLOWED_HOSTS")
	}
	if c.CredentialsRef != nil {
		if *c.CredentialsRef != "SOURCE" {
			return s, errors.New("credentials_env_ref must be SOURCE or null")
		}
		s.Username = os.Getenv("SOURCE_USERNAME")
		s.Password = os.Getenv("SOURCE_PASSWORD")
		if s.Username == "" || s.Password == "" {
			return s, errors.New("referenced credentials are not configured")
		}
	}
	return s, nil
}
func fingerprint(s source) string {
	hash := sha256.Sum256([]byte(s.Endpoint + "\x00" + s.Index + "\x00" + s.SourceID))
	return hex.EncodeToString(hash[:])
}
func writeConfig(path string, c configuration) error {
	data, err := json.Marshal(c)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".configuration-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

type manager struct {
	mu       sync.RWMutex
	pollMu   sync.Mutex
	active   source
	config   configuration
	p        *poller
	health   *health
	basePath string
}

func (m *manager) serve(w http.ResponseWriter, r *http.Request) {
	m.mu.RLock()
	s, c := m.active, m.config
	m.mu.RUnlock()
	if r.URL.Path == "/configuration" && r.Method == "GET" {
		respond(w, 200, c)
		return
	}
	if (r.URL.Path == "/configuration" && r.Method == "PUT") || (r.URL.Path == "/configuration/test" && r.Method == "POST") {
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		dec.DisallowUnknownFields()
		var next configuration
		if dec.Decode(&next) != nil || dec.Decode(new(any)) != io.EOF {
			failure(w, 400, errors.New("invalid source configuration"))
			return
		}
		candidate, err := next.source(s.Client, s.SourceID)
		if err != nil {
			failure(w, 400, err)
			return
		}
		if err = candidate.test(r.Context()); err != nil {
			failure(w, 502, err)
			return
		}
		if r.URL.Path == "/configuration/test" {
			respond(w, 200, map[string]any{"connected": true})
			return
		}
		m.pollMu.Lock()
		defer m.pollMu.Unlock()
		if r.Context().Err() != nil {
			return
		}
		path := m.basePath + "." + fingerprint(candidate)
		state, err := loadCheckpoint(path, fingerprint(candidate))
		if err == nil {
			err = writeConfig(m.basePath+".source.json", next)
		}
		if err != nil {
			failure(w, 500, errors.New("configuration persistence failed"))
			return
		}
		m.p.source = candidate
		m.p.path = path
		m.p.state = state
		m.mu.Lock()
		m.active = candidate
		m.config = next
		m.mu.Unlock()
		m.health.mu.Lock()
		m.health.LastSuccess = time.Time{}
		m.health.LastError = ""
		m.health.mu.Unlock()
		respond(w, 200, next)
		return
	}
	if r.URL.Path == "/logs/metrics" && r.Method == "GET" {
		s.metrics(w, r)
		return
	}
	if r.URL.Path == "/logs" && r.Method == "GET" {
		s.recent(w, r)
		return
	}
	handlers(s, m.health).ServeHTTP(w, r)
}
