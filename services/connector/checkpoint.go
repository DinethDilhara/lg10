package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"
)

var errCheckpointConfiguration = errors.New("checkpoint belongs to another source configuration; use a new checkpoint volume/path")

type checkpoint struct {
	Configuration string               `json:"configuration"`
	Through       time.Time            `json:"through"`
	EventID       string               `json:"event_id"`
	Seen          map[string]time.Time `json:"seen"`
}

func loadCheckpoint(path, config string) (checkpoint, error) {
	s := checkpoint{Configuration: config, Through: time.Unix(0, 0).UTC(), Seen: map[string]time.Time{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	if err = json.Unmarshal(data, &s); err != nil {
		return s, err
	}
	if s.Configuration != config {
		return s, errCheckpointConfiguration
	}
	if s.Seen == nil || s.Through.IsZero() {
		return s, errors.New("invalid checkpoint state")
	}
	return s, nil
}
func saveCheckpoint(path string, s checkpoint) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".checkpoint-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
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
	if err = os.Rename(name, path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
func (s *checkpoint) prune(overlap time.Duration) {
	for id, stamp := range s.Seen {
		if stamp.Before(s.Through.Add(-overlap)) {
			delete(s.Seen, id)
		}
	}
}
