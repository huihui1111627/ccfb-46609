package sim

// WebTick drives one lighter scheduling cycle for the live dashboard:
// a small burst of requests (rush-biased by the virtual clock's minute),
// then a controller pass, then a clock advance.
func (r *Runner) WebTick() {
	tick := r.webTicks
	r.webTicks++

	nReq := 2
	if tick < 30 { // opening hour on the dashboard clock
		nReq = 6
	}
	surge := tick == 10 || tick == 11 || tick == 25
	if surge {
		nReq += 4
	}
	for i := 0; i < nReq; i++ {
		_ = r.generateRequest(tick, surge)
	}
	if tick == 5 || tick == 20 {
		_ = r.generateImpossible()
	}
	r.ctl.Tick()
	r.clk.Advance(r.cfg.TickInterval)
}

// InjectFailure arms one runtime-side or kernel-side fault for the next
// adjustment Apply, alternating so the UI shows both retry flavors.
func (r *Runner) InjectFailure() {
	r.faultFlip = !r.faultFlip
	if r.faultFlip {
		r.rt.FailNext(1)
	} else {
		r.k.FailNext(1)
	}
}

// WebTickCount reports how many live ticks have run.
func (r *Runner) WebTickCount() int { return r.webTicks }
