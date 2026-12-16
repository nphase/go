// Copyright 2026 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build goexperiment.iouring && linux && (amd64 || arm64) && !race && !asan && !msan

package poll

import "sync/atomic"

// Each open file learns independently. Count successful application
// operations only. No synthetic reads or writes are issued by the tuner.
type directTuner struct {
	load     atomic.Int32
	four     atomic.Bool
	samples  atomic.Uint32
	updating atomic.Bool
	// Only the goroutine holding updating touches the window state.
	window directWindow
}

type directWindow struct {
	start, baseline int64
	probe           bool
	hold            uint8
}

func (t *directTuner) width(n int32) uint32 {
	if n <= 16 {
		return 0
	}
	if n >= 49 && t.four.Load() {
		return 4
	}
	return 2
}

// An operation can finish after a transition. Do not mix the wrong
// width into a new measurement. Sample the clock only every 4096 calls.
func (t *directTuner) completed(width uint32) {
	if (width == 4) != t.four.Load() || t.samples.Add(1)%4096 != 0 || !t.updating.CompareAndSwap(false, true) {
		return
	}
	defer t.updating.Store(false)
	if (width == 4) != t.four.Load() {
		return
	}
	t.four.Store(t.window.next(runtimeNano(), width == 4))
}

// Compare adjacent high-load windows. Prefer two rings unless four
// increase throughput by at least 8%. Hold a decision for 16 windows
// before probing again. Discard gaps larger than 250 ms.
func (w *directWindow) next(now int64, four bool) bool {
	ns := now - w.start
	if w.start == 0 || ns <= 0 || ns > 250000000 {
		*w = directWindow{start: now}
		return false
	}
	w.start = now
	if w.hold > 0 {
		w.hold--
		return four
	}
	if !w.probe {
		w.baseline = ns
		w.probe = true
		return !four
	}
	w.probe = false
	w.hold = 16
	twoTime, fourTime := w.baseline, ns
	if !four {
		twoTime, fourTime = ns, w.baseline
	}
	return twoTime*100 >= fourTime*108
}
