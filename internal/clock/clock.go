// Package clock defines a virtual clock so the morning-rush simulation is
// fully deterministic, while the live web mode uses the real wall clock.
package clock

import "time"

type Clock interface {
	Now() time.Time
	// Advance moves the clock by d. Restart downtime is simulated this way.
	Advance(d time.Duration)
}

// Virtual is driven manually by the simulation driver.
type Virtual struct{ t time.Time }

func NewVirtual(start time.Time) *Virtual  { return &Virtual{t: start} }
func (c *Virtual) Now() time.Time          { return c.t }
func (c *Virtual) Advance(d time.Duration) { c.t = c.t.Add(d) }

// Real wraps the wall clock; Advance is a no-op.
type Real struct{ Base time.Time }

func NewReal() *Real                  { return &Real{Base: time.Now()} }
func (c *Real) Now() time.Time        { return time.Now() }
func (c *Real) Advance(time.Duration) {}
