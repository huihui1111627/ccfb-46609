package controller

import (
	"encoding/json"

	"skiagent/internal/wal"
)

// Replay rebuilds controller-side state from the journal after an agent
// restart. The cgroup tree and containers themselves survived (the node
// layer reconciles its ledger from them), so this only reconstructs
// request records, sequence counters, timeline and stats.
//
// In-flight (Applying) requests found in the journal are returned to the
// queue: their reservation is gone with the process and Reconcile() has
// already rebuilt the ledger without it.
func (c *Controller) Replay() error {
	if c.journal == nil {
		return nil
	}
	c.reqs = map[string]*Request{}
	c.order = nil
	c.timeline = nil
	c.stats = Stats{}
	var maxSeq int64

	err := c.journal.Replay(func(ev wal.Event) error {
		if ev.Seq > maxSeq {
			maxSeq = ev.Seq
		}
		switch ev.Type {
		case wal.EvRequestQueued:
			r, err := decodeRequest(ev.Payload)
			if err != nil {
				return err
			}
			c.ingest(r)
			c.stats.Submitted++
			c.timeline = append(c.timeline, TimelineEvent{
				At: nanoTime(ev.AtUnixNano), RequestID: r.ID, Container: r.ContainerID,
				Kind: "ReplayQueued", Detail: "WAL 回放: 请求重新入队",
			})
		case wal.EvRequestStarted:
			r, err := decodeRequest(ev.Payload)
			if err != nil {
				return err
			}
			c.ingest(r)
		case wal.EvRequestApplied:
			r, err := decodeRequest(ev.Payload)
			if err != nil {
				return err
			}
			c.ingest(r)
			c.stats.Effective++
			c.stats.TotalWait += r.WaitDuration
			if r.WaitDuration > c.stats.MaxWait {
				c.stats.MaxWait = r.WaitDuration
			}
			if r.ApplyDuration > c.stats.MaxApply {
				c.stats.MaxApply = r.ApplyDuration
			}
		case wal.EvRequestFailed:
			r, err := decodeRequest(ev.Payload)
			if err != nil {
				return err
			}
			c.ingest(r)
			c.stats.InjectedFailures++
		case wal.EvRequestRejected:
			r, err := decodeRequest(ev.Payload)
			if err != nil {
				return err
			}
			c.ingest(r)
			switch r.Status {
			case StatusImpossible:
				c.stats.Impossible++
			case StatusSuperseded:
				c.stats.Superseded++
			default:
				c.stats.Rejected++
			}
		case wal.EvNodeRestart:
			c.stats.Restarts++
		}
		return nil
	})
	if err != nil {
		return err
	}
	c.seq = maxSeq

	// Any request still Applying when the process died goes back to the
	// queue with its original QueuedAt, so wait accounting stays honest.
	for _, r := range c.reqs {
		if r.Status == StatusApplying {
			r.Status = StatusQueued
			r.StartedAt = nil
			r.reservation = zeroResources()
		}
	}
	return nil
}

func (c *Controller) ingest(r *Request) {
	if _, exists := c.reqs[r.ID]; !exists {
		c.order = append(c.order, r.ID)
	}
	c.reqs[r.ID] = r
}

func decodeRequest(raw json.RawMessage) (*Request, error) {
	var r Request
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, err
	}
	return &r, nil
}
