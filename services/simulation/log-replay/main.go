package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"lgten/contracts"
)

var bglLine = regexp.MustCompile(`^(\S+)\s+(\d+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(.*)$`)

type fixture struct {
	EventTime string `json:"event_time"`
	Host      string `json:"host"`
	Service   string `json:"service"`
	Severity  string `json:"severity"`
	Message   string `json:"message"`
}

func parse(line, format string) (contracts.Log, string, error) {
	var e contracts.Log
	if format == "bgl" {
		p := bglLine.FindStringSubmatch(line)
		if p == nil {
			return e, "", errors.New("invalid BGL record: expected label, epoch, date, node, timestamp, node, type, component, level, message")
		}
		epoch, err := strconv.ParseInt(p[2], 10, 64)
		if err != nil {
			return e, "", err
		}
		// Epoch is authoritative UTC; the printed BGL wall clock has no timezone.
		e.EventTime = time.Unix(epoch, 0).UTC().Format(time.RFC3339Nano)
		e.Host, e.Service, e.Severity, e.Message = p[4], p[8], strings.ToUpper(p[9]), p[10]
		e.Attributes = map[string]any{"original_timestamp": p[5], "category": p[7]}
		switch e.Severity {
		case "TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL":
		default:
			e.Severity = "UNKNOWN"
		}
		return e, p[1], nil
	}
	if format != "fixture" {
		return e, "", errors.New("format must be fixture or bgl")
	}
	var f fixture
	d := json.NewDecoder(strings.NewReader(line))
	d.DisallowUnknownFields()
	if err := d.Decode(&f); err != nil {
		return e, "", err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return e, "", errors.New("unexpected trailing JSON")
	}
	e.EventTime, e.Host, e.Service, e.Severity, e.Message = f.EventTime, f.Host, f.Service, f.Severity, f.Message
	return e, "", nil
}

func stableID(source, digest string, line int) string {
	h := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d", source, digest, line)))
	return hex.EncodeToString(h[:])
}

func run(ctx context.Context) error {
	dataset := flag.String("dataset", "", "input dataset path")
	format := flag.String("format", "fixture", "fixture or bgl")
	rate := flag.Float64("rate", 10, "records per second")
	source := flag.String("source-id", "demo", "stable source identifier")
	output := flag.String("output", "/logs/replay.jsonl", "append-only Fluent Bit input")
	labels := flag.String("labels", "", "separate BGL evaluation labels JSONL (required for bgl)")
	startArg := flag.String("start-time", "", "optional fixed UTC ingestion start for reproducibility")
	loop := flag.Bool("loop", false, "repeat the dataset with fresh event IDs for each live demo pass")
	limit := flag.Int("limit", 0, "maximum records; 0 means all")
	flag.Parse()
	if *dataset == "" || *rate <= 0 || *rate > 100000 || math.IsNaN(*rate) || math.IsInf(*rate, 0) || *limit < 0 {
		return errors.New("dataset and a finite rate in (0,100000] are required; limit must be nonnegative")
	}
	if *format == "bgl" && *labels == "" {
		return errors.New("BGL requires -labels pointing outside the tailed log directory")
	}
	if *loop && *startArg != "" {
		return errors.New("loop mode requires live ingestion timestamps")
	}
	for _, p := range []string{*dataset, *labels} {
		if p != "" {
			a, _ := filepath.Abs(p)
			b, _ := filepath.Abs(*output)
			if a == b {
				return errors.New("input, labels and output must be separate files")
			}
		}
	}
	if *labels != "" {
		a, _ := filepath.Abs(*labels)
		b, _ := filepath.Abs(filepath.Dir(*output))
		rel, _ := filepath.Rel(b, a)
		if rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return errors.New("labels must be outside the tailed directory")
		}
	}
	in, err := os.Open(*dataset)
	if err != nil {
		return err
	}
	defer in.Close()
	hash := sha256.New()
	if _, err = io.Copy(hash, in); err != nil {
		return err
	}
	digest := hex.EncodeToString(hash.Sum(nil))
	if _, err = in.Seek(0, 0); err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(*output), 0755); err != nil {
		return err
	}
	out, err := os.OpenFile(*output, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer out.Close()
	var lab *os.File
	if *labels != "" {
		if err = os.MkdirAll(filepath.Dir(*labels), 0755); err != nil {
			return err
		}
		lab, err = os.OpenFile(*labels, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		defer lab.Close()
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		identity := digest
		if *loop {
			identity += ":" + rand.Text()
		}
		count, err := replayPass(ctx, in, out, lab, *format, *source, digest, identity, *startArg, *rate, *limit)
		if err != nil || !*loop || ctx.Err() != nil {
			return err
		}
		if count == 0 {
			return errors.New("cannot loop an empty dataset")
		}
		if _, err := in.Seek(0, 0); err != nil {
			return err
		}
	}
}

func replayPass(ctx context.Context, in io.Reader, out, lab *os.File, format, source, digest, identity, startArg string, rate float64, limit int) (int, error) {
	start := time.Now().UTC()
	var err error
	if startArg != "" {
		start, err = time.Parse(time.RFC3339Nano, startArg)
		if err != nil || !strings.HasSuffix(startArg, "Z") {
			return 0, errors.New("start-time must be UTC RFC3339 ending in Z")
		}
	}
	wallStart := time.Now()
	scan := bufio.NewScanner(in)
	scan.Buffer(make([]byte, 65536), 512*1024)
	n := 0
	for scan.Scan() {
		if limit > 0 && n >= limit {
			break
		}
		delay := time.Duration(float64(n) / rate * float64(time.Second))
		timer := time.NewTimer(max(time.Until(wallStart.Add(delay)), 0))
		select {
		case <-ctx.Done():
			timer.Stop()
			return n, nil
		case <-timer.C:
		}
		n++
		e, label, err := parse(scan.Text(), format)
		if err != nil {
			return n, fmt.Errorf("line %d: %w", n, err)
		}
		e.SchemaVersion, e.SourceID, e.EventID = "1.0.0", source, stableID(source, identity, n)
		e.IngestedAt = start.Add(delay).Format(time.RFC3339Nano)
		data, err := json.Marshal(e)
		if err != nil {
			return n, err
		}
		if _, err = contracts.DecodeLog(data); err != nil {
			return n, fmt.Errorf("line %d: %w", n, err)
		}
		// Keep answer keys separate. No raw BGL line or label enters the log event.
		if lab != nil {
			if err = json.NewEncoder(lab).Encode(map[string]any{"event_id": e.EventID, "line": n, "label": label, "dataset_sha256": digest}); err != nil {
				return n, err
			}
			if err = lab.Sync(); err != nil {
				return n, err
			}
		}
		if _, err = out.Write(append(data, '\n')); err != nil {
			return n, err
		}
		if err = out.Sync(); err != nil {
			return n, err
		}
	}
	if err = scan.Err(); err != nil {
		return n, err
	}
	log.Printf("replayed records=%d source_id=%s dataset_sha256=%s", n, source, digest)
	return n, nil
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
