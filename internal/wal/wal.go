// Package wal is a minimal append-only JSONL journal the node agent writes
// before mutating any state. When the node process restarts mid-rush the
// controller replays it to reconstruct the resource ledger and every
// request's lifecycle.
package wal

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sync"
)

type EventType string

const (
	EvContainerCreated EventType = "container_created"
	EvRequestQueued    EventType = "request_queued"
	EvRequestStarted   EventType = "request_started"
	EvRequestApplied   EventType = "request_applied"
	EvRequestFailed    EventType = "request_failed"
	EvRequestRejected  EventType = "request_rejected"
	EvNodeRestart      EventType = "node_restart"
)

// Event is one journal record. Payload carries type-specific JSON.
type Event struct {
	Seq        int64           `json:"seq"`
	Type       EventType       `json:"type"`
	AtUnixNano int64           `json:"at"`
	Payload    json.RawMessage `json:"payload"`
}

type Log struct {
	mu  sync.Mutex
	f   *os.File
	w   *bufio.Writer
	seq int64
}

// Open opens (or creates) the journal at path.
func Open(path string) (*Log, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	// Determine current sequence by scanning existing records.
	seq, err := scanSeq(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, err
	}
	return &Log{f: f, w: bufio.NewWriter(f), seq: seq}, nil
}

func scanSeq(f *os.File) (int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<22)
	var last int64
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var ev Event
		if err := json.Unmarshal(line, &ev); err != nil {
			return 0, err
		}
		last = ev.Seq
	}
	return last, sc.Err()
}

// Append writes one record and fsyncs, so a simulated kill cannot lose it.
func (l *Log) Append(t EventType, atNano int64, payload any) (Event, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Event{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seq++
	ev := Event{Seq: l.seq, Type: t, AtUnixNano: atNano, Payload: raw}
	line, err := json.Marshal(ev)
	if err != nil {
		return Event{}, err
	}
	if _, err := l.w.Write(line); err != nil {
		return Event{}, err
	}
	if err := l.w.WriteByte('\n'); err != nil {
		return Event{}, err
	}
	if err := l.w.Flush(); err != nil {
		return Event{}, err
	}
	return ev, l.f.Sync()
}

// Replay reads every record in order.
func (l *Log) Replay(handle func(Event) error) error {
	l.mu.Lock()
	if err := l.w.Flush(); err != nil {
		l.mu.Unlock()
		return err
	}
	l.mu.Unlock()
	if _, err := l.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	defer l.f.Seek(0, io.SeekEnd)
	sc := bufio.NewScanner(l.f)
	sc.Buffer(make([]byte, 1<<20), 1<<22)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var ev Event
		if err := json.Unmarshal(sc.Bytes(), &ev); err != nil {
			return err
		}
		if err := handle(ev); err != nil {
			if errors.Is(err, errStopReplay) {
				return nil
			}
			return err
		}
	}
	return sc.Err()
}

var errStopReplay = errors.New("replay stopped")

func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.w.Flush(); err != nil {
		return err
	}
	return l.f.Close()
}
