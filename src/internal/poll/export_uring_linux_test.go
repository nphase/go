// Copyright 2026 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build goexperiment.iouring && linux && (amd64 || arm64) && !race && !asan && !msan

package poll

import (
	"sync/atomic"
	"unsafe"
)

func RingCompletions() (uint32, error) {
	var sum uint32
	for i := range fileRings[:ConfiguredRingLimit()] {
		r, err := fileRings[i].get()
		if err != nil {
			return 0, err
		}
		sum += atomic.LoadUint32(r.cqHead)
	}
	return sum, nil
}

func RingEnters() uint64 {
	var sum uint64
	for i := range fileRings[:ConfiguredRingLimit()] {
		r, err := fileRings[i].get()
		if err != nil {
			return 0
		}
		r.mu.Lock()
		sum += r.enters
		r.mu.Unlock()
	}
	return sum
}

// Simulate the shared head after an interrupted enter. Collect only
// callers released to use the synchronous fallback.
func RingRollback(start, count, consumed uint32) (uint32, []uint64) {
	head, tail := start+consumed, start+count
	r := fileRing{slots: make([]uringSlot, uringDepth), sqHead: &head, sqTail: &tail, sqes: make([]uringSQE, uringDepth)}
	for i := range count {
		id := uint64((i*37 + 7) % uringDepth)
		r.sqes[(start+i)%uringDepth].id = id
		r.slots[id].done = make(chan int32, 2)
	}
	r.finishBatch(start, count)
	var fallback []uint64
	for i := range count {
		id := r.sqes[(start+i)%uringDepth].id
		ch := r.slots[id].done
		for len(ch) > 0 {
			if <-ch != uringFallback {
				panic("unexpected slot signal")
			}
			fallback = append(fallback, uint64(i))
		}
	}
	return tail, fallback
}

// Inspect the last entry on each ring only after the test has drained it.
// The caller submits one request per ring sequentially, so no concurrent
// publisher can replace those entries during inspection.
func CheckRingOps(write, fixed bool) (int, bool) {
	want := uint8(uringRead)
	if write {
		want = uringWrite
	}
	if fixed {
		want = uringReadFixed
		if write {
			want = uringWriteFixed
		}
	}
	for i := range fileRings[:ConfiguredRingLimit()] {
		r, err := fileRings[i].get()
		if err != nil {
			return i, false
		}
		r.mu.Lock()
		tail := atomic.LoadUint32(r.sqTail)
		sqe := r.sqes[(tail-1)%uringDepth]
		good := sqe.op == want && atomic.LoadUint32(r.sqHead) == tail
		if fixed {
			good = good && sqe.id < uint64(uringDepth) && sqe.length == uringBlock &&
				sqe.addr == uint64(uintptr(unsafe.Pointer(&r.fixed[sqe.id*uringBlock])))
		}
		r.mu.Unlock()
		if !good {
			return i, false
		}
	}
	return len(fileRings), true
}

const TestRingCount = len(fileRings)

func DirectSyncs() uint64 { return directSyncCount.Load() }

// Simulate concurrent callers for deterministic boundary checks. These
// tests run serially and always restore the count before returning.
func AddDirectLoad(n int32) int32 { return directOutstanding.Add(n) }
func RingHeads() [TestRingCount]uint32 {
	var heads [TestRingCount]uint32
	for i := range fileRings[:ConfiguredRingLimit()] {
		r, err := fileRings[i].get()
		if err == nil {
			heads[i] = atomic.LoadUint32(r.cqHead)
		}
	}
	return heads
}

// Only prewarm rings that this process can select. In particular, off
// must work on a kernel that rejects setup, even in benchmark mode.
func ConfiguredRingLimit() uint32 {
	r, w, _ := ConfiguredWidths(1<<31 - 1)
	return max(r, w)
}
func ConfiguredWidths(n int32) (uint32, uint32, bool) {
	return directConfig.read.width(n), directConfig.write.width(n), directConfigValid
}
func ParseDirectWidths(s string, n int32) (uint32, uint32, bool) {
	c, ok := parseDirectConfig(s)
	return c.read.width(n), c.write.width(n), ok
}

func RingDepth() (uint32, bool)              { return uringDepth, depthValid }
func ParseRingDepth(s string) (uint32, bool) { return parseRingDepth(s) }

func DirectOwners() int {
	directOwners.Lock()
	defer directOwners.Unlock()
	return directOwners.count
}
func CheckDirectIdle() bool {
	directOwners.Lock()
	defer directOwners.Unlock()
	if directOwners.count != 0 {
		return false
	}
	for i := range fileRings {
		if fileRings[i].ring != nil {
			return false
		}
	}
	return true
}
func ReserveRingSlots() (func(), error) {
	r, err := fileRings[0].get()
	if err != nil {
		return nil, err
	}
	held := make([]*uringSlot, uringDepth)
	for i := range held {
		held[i] = <-r.free
	}
	return func() {
		for _, s := range held {
			r.free <- s
		}
	}, nil
}
func HasDirectRef(fd *FD) bool { return atomic.LoadUint64(&fd.fdmu.state)&mutexRefMask != 0 }
func BreakNotification() (func() bool, error) {
	r, err := fileRings[0].get()
	if err != nil {
		return nil, err
	}
	return r.disabled.Load, r.event.Close()
}
func ProbeDirectWindows(durations []int64) []bool {
	var w directWindow
	now := int64(1)
	four := w.next(now, false)
	var widths []bool
	for _, d := range durations {
		now += d
		four = w.next(now, four)
		widths = append(widths, four)
	}
	return widths
}
func FeedbackWidths() [6]uint32 {
	var a, b directTuner
	a.four.Store(true)
	return [6]uint32{a.width(16), a.width(17), a.width(48), a.width(49), b.width(49), a.width(1)}
}

// The test holds an eligible file open until it has checked the mapping.
func RingBufferRange() (uintptr, uintptr, error) {
	r, err := fileRings[0].get()
	if err != nil {
		return 0, 0, err
	}
	start := uintptr(unsafe.Pointer(&r.fixed[0]))
	return start, start + uintptr(len(r.fixed)), nil
}

func RingUsesThread() (bool, error) {
	r, err := fileRings[0].get()
	if err != nil {
		return false, err
	}
	return r.kick != nil, nil
}
