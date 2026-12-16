// Copyright 2026 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build goexperiment.iouring && linux && (amd64 || arm64) && !race && !asan && !msan

package poll_test

import (
	"bytes"
	"errors"
	"fmt"
	"internal/poll"
	"internal/syscall/unix"
	"io"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

func init() {
	ringCompletions = poll.RingCompletions
	ringEnters = poll.RingEnters
	directSyncs = poll.DirectSyncs
	ringHeads = poll.RingHeads
}

func TestIOUring(t *testing.T) {
	path := t.TempDir() + "/blocks"
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR|syscall.O_DIRECT, 0600)
	mode := os.Getenv("GO_TEST_URING")
	if err != nil {
		if mode == "" && (errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.EOPNOTSUPP)) {
			t.Skip(err)
		}
		t.Fatal(err)
	}
	defer f.Close()
	before, setup := poll.RingCompletions()
	enters := poll.RingEnters()
	syncStart := poll.DirectSyncs()
	t.Logf("ring setup: %v", setup)
	if (mode == "required" || mode == "enter-blocked") && setup != nil {
		t.Fatal(setup)
	}
	if mode == "blocked" && poll.ConfiguredRingLimit() != 0 && setup == nil {
		t.Fatal("expected blocked setup")
	}

	// Exceed the slot count and wrap both queues repeatedly.
	const workers, rounds = 256, 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range workers {
		wg.Go(func() {
			b := directBlock()
			want := bytes.Repeat([]byte{byte(i)}, 4096)
			off := int64(i * 4096)
			<-start
			for round := range rounds {
				want[1] = byte(round + 1)
				copy(b, want)
				if n, err := f.WriteAt(b, off); err != nil || n != len(b) {
					t.Errorf("write %d: %d %v", i, n, err)
					return
				}
				clear(b)
				if n, err := f.ReadAt(b, off); err != nil || n != len(b) || !bytes.Equal(b, want) {
					t.Errorf("read %d: %d %v", i, n, err)
					return
				}
			}
		})
	}
	close(start)
	for range 4 {
		runtime.GC()
	}
	wg.Wait()
	b := directBlock()
	if n, err := f.ReadAt(b, workers*4096); n != 0 || err != io.EOF {
		t.Fatalf("EOF: %d %v", n, err)
	}
	ro, err := os.OpenFile(path, syscall.O_DIRECT|os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if n, err := ro.WriteAt(b, 0); n != 0 || !errors.Is(err, syscall.EBADF) {
		t.Fatalf("read-only: %d %v", n, err)
	}
	buffered, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer buffered.Close()
	if _, err := buffered.ReadAt(b[:1], 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ReadAt(b, 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
	after, _ := poll.RingCompletions()
	t.Logf("CQEs consumed: %d, enter calls: %d", after-before, poll.RingEnters()-enters)
	if mode == "enter-blocked" && after != before {
		t.Fatal("unexpected ring completion with enter blocked")
	}
	synchronous := poll.DirectSyncs() - syncStart
	t.Logf("intentional synchronous calls: %d", synchronous)
	if poll.AddDirectLoad(0) != 0 {
		t.Fatal("outstanding count leaked")
	}
	if mode == "required" && uint64(after-before)+synchronous != workers*rounds*2+2 {
		t.Fatal("unexpected completion count")
	}
}

// Race Close against callers that may be waiting for a slot. A successful
// read must still refer to the original file, even if its number is reused.
func TestIOUringClose(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/data"
	want := bytes.Repeat([]byte{0x5a}, 4096)
	if err := os.WriteFile(path, want, 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECT, 0)
	if err != nil {
		if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.EOPNOTSUPP) {
			t.Skip(err)
		}
		t.Fatal(err)
	}
	defer f.Close()
	var wg sync.WaitGroup
	first := make(chan struct{}, 1)
	for range 256 {
		wg.Go(func() {
			b := directBlock()
			for range 8 {
				n, err := f.ReadAt(b, 0)
				if errors.Is(err, os.ErrClosed) {
					return
				}
				select {
				case first <- struct{}{}:
				default:
				}
				if n != len(want) || err != nil || !bytes.Equal(b, want) {
					t.Errorf("unexpected read during Close: %d %v", n, err)
					return
				}
			}
		})
	}
	<-first
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	for range 32 {
		other, err := os.Open(os.DevNull)
		if err != nil {
			t.Fatal(err)
		}
		other.Close()
	}
	wg.Wait()
}

func TestIOUringPartialEnter(t *testing.T) {
	for _, start := range []uint32{0, 125, ^uint32(0) - 3} {
		depth, _ := poll.RingDepth()
		for _, count := range []uint32{1, depth / 2, depth} {
			for consumed := uint32(0); consumed <= count; consumed++ {
				tail, retry := poll.RingRollback(start, count, consumed)
				if tail != start+consumed || len(retry) != int(count-consumed) {
					t.Fatalf("start %d, consumed %d/%d: tail %d, retry %v", start, consumed, count, tail, retry)
				}
				for i, index := range retry {
					if index != uint64(consumed)+uint64(i) {
						t.Fatalf("incorrect fallback for consumed %d/%d: %v", consumed, count, retry)
					}
				}
			}
		}
	}
}

// Check that aligned 4 KiB requests actually select registered buffers
// and 8 KiB requests still use the ordinary pinned path on every ring.
func TestIOUringMixedSizes(t *testing.T) {
	if os.Getenv("GOIOURING") == "learn" {
		t.Skip("requires load injection")
	}
	if os.Getenv("GO_TEST_URING") != "required" {
		t.Skip("requires strict ring mode")
	}
	f, err := os.OpenFile(t.TempDir()+"/mixed", os.O_CREATE|os.O_EXCL|os.O_RDWR|syscall.O_DIRECT, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if r, w, _ := poll.ConfiguredWidths(65); r != 4 || w != 4 {
		t.Skip("requires four rings for reads and writes at load 65")
	}
	poll.AddDirectLoad(64)
	defer poll.AddDirectLoad(-64)
	for _, size := range []int{4096, 8192, 4096} {
		raw := make([]byte, size+4096)
		i := int(-uintptr(unsafe.Pointer(&raw[0])) & 4095)
		b := raw[i : i+size]
		for _, write := range []bool{true, false} {
			before, err := poll.RingCompletions()
			if err != nil {
				t.Fatal(err)
			}
			for j := range poll.TestRingCount {
				off := int64(j * 8192)
				want := bytes.Repeat([]byte{byte(j + size/4096)}, size)
				if write {
					copy(b, want)
					if n, err := f.WriteAt(b, off); err != nil || n != size {
						t.Fatalf("write: %d %v", n, err)
					}
				} else {
					clear(b)
					if n, err := f.ReadAt(b, off); err != nil || n != size || !bytes.Equal(b, want) {
						t.Fatalf("read: %d %v", n, err)
					}
				}
			}
			after, err := poll.RingCompletions()
			if err != nil || after-before != uint32(poll.TestRingCount) {
				t.Fatalf("unexpected CQE count: %d %v", after-before, err)
			}
			if j, ok := poll.CheckRingOps(write, size == 4096); !ok {
				t.Fatalf("ring %d: unexpected SQE for size %d, write %v", j, size, write)
			}
		}
	}
}

func TestIOUringPolicies(t *testing.T) {
	for _, tc := range []struct {
		s    string
		n    int32
		r, w uint32
	}{
		{"", 8, 0, 0}, {"auto", 9, 1, 1}, {"auto", 24, 1, 1}, {"auto", 25, 2, 2},
		{"auto", 48, 2, 2}, {"auto", 49, 4, 4}, {"off", 128, 0, 0},
		{"1", 1, 1, 1}, {"2", 1, 2, 2}, {"4", 1, 4, 4},
		{"read=off", 128, 0, 4}, {"write=2", 1, 0, 2}, {"read=auto,write=off", 49, 4, 0},
		{"write=1,read=4", 1, 4, 1}, {"read=17:33:65,write=2", 16, 0, 2},
		{"17:33:65", 17, 1, 1}, {"17:33:65", 32, 1, 1}, {"17:33:65", 33, 2, 2},
		{"17:33:65", 64, 2, 2}, {"17:33:65", 65, 4, 4}, {"1:2:2147483647", 2147483647, 4, 4},
	} {
		r, w, ok := poll.ParseDirectWidths(tc.s, tc.n)
		if !ok || r != tc.r || w != tc.w {
			t.Errorf("%q at %d: %d %d %v", tc.s, tc.n, r, w, ok)
		}
	}
	for _, s := range []string{"0", "3", "8", "read=", "reads=2", "off,auto", "read=1,read=2", "write=2,write=2", "read=1,", "read=4,write=3", "=off", "read==1", " off", "0:2:3", "1:1:3", "3:2:1", "1:2", "1:2:3:", "1::3", "-1:2:3", "1:2:2147483648", "1:2:999999999999999999999999"} {
		if r, w, ok := poll.ParseDirectWidths(s, 128); ok || r != 0 || w != 0 {
			t.Errorf("accepted invalid %q", s)
		}
	}
}

// Verify actual CQE counts on each ring for both directions, including
// the case where only one direction should issue synchronous syscalls.
func TestIOUringRouting(t *testing.T) {
	if os.Getenv("GOIOURING") == "learn" {
		t.Skip("uses per-file feedback tests")
	}
	if os.Getenv("GO_TEST_URING") != "required" {
		t.Skip("requires strict ring mode")
	}
	f, err := os.OpenFile(t.TempDir()+"/routing", os.O_CREATE|os.O_EXCL|os.O_RDWR|syscall.O_DIRECT, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b := directBlock()
	setting := os.Getenv("GOIOURING")
	for _, n := range []int32{1, 8, 9, 16, 17, 24, 25, 32, 33, 48, 49, 64, 65, 128, 48, 24, 8, 1} {
		r, w, valid := poll.ConfiguredWidths(n)
		x, y, ok := poll.ParseDirectWidths(setting, n)
		if _, depthOK := poll.RingDepth(); !depthOK {
			x, y, ok = 0, 0, false
		}
		if x != r || y != w || ok != valid {
			t.Fatalf("startup policy mismatch for %q", setting)
		}
		t.Logf("policy=%q valid=%t load=%d read=%d write=%d", setting, valid, n, r, w)
		func() {
			poll.AddDirectLoad(n - 1)
			defer poll.AddDirectLoad(1 - n)
			for _, write := range []bool{true, false} {
				width := r
				if write {
					width = w
				}
				before, syncStart := poll.RingHeads(), poll.DirectSyncs()
				for i := range 4 {
					off := int64(i * 4096)
					want := bytes.Repeat([]byte{byte(i + int(n))}, len(b))
					if write {
						copy(b, want)
						if k, err := f.WriteAt(b, off); err != nil || k != len(b) {
							t.Fatalf("write: %d %v", k, err)
						}
					} else {
						clear(b)
						if k, err := f.ReadAt(b, off); err != nil || k != len(b) || !bytes.Equal(b, want) {
							t.Fatalf("read: %d %v", k, err)
						}
					}
				}
				for i, h := range poll.RingHeads() {
					var want uint32
					if uint32(i) < width {
						want = 4 / width
					}
					if h-before[i] != want {
						t.Fatalf("load %d write %v ring %d delta %d, want %d", n, write, i, h-before[i], want)
					}
				}
				wantSync := uint64(0)
				if width == 0 {
					wantSync = 4
				}
				if poll.DirectSyncs()-syncStart != wantSync {
					t.Fatalf("incorrect synchronous count at load %d", n)
				}
			}
		}()
		if poll.AddDirectLoad(0) != 0 {
			t.Fatal("outstanding count leaked")
		}
	}
}

func TestIOUringDepth(t *testing.T) {
	for s, want := range map[string]uint32{"": 32, "8": 8, "16": 16, "32": 32, "64": 64, "128": 128, "256": 256} {
		if got, ok := poll.ParseRingDepth(s); !ok || got != want {
			t.Errorf("depth %q: %d %v", s, got, ok)
		}
	}
	for _, s := range []string{"0", "1", "-8", "4", "12", "33", "064", "512", "8 ", "4294967296"} {
		if _, ok := poll.ParseRingDepth(s); ok {
			t.Errorf("accepted depth %q", s)
		}
	}
	d, ok := poll.RingDepth()
	setting := os.Getenv("GOIOURINGDEPTH")
	if setting == "" && os.Getenv("GOIOURING") == "learn" {
		setting = "128"
	}
	if want, valid := poll.ParseRingDepth(setting); d != want || valid != ok {
		t.Fatal("startup depth mismatch")
	}
	t.Logf("depth=%d valid=%v", d, ok)
}

func TestIOUringFeedback(t *testing.T) {
	if got := poll.FeedbackWidths(); got != [6]uint32{0, 2, 2, 4, 2, 0} {
		t.Fatalf("file separation and load cutoffs: %v", got)
	}
	for _, tc := range []struct {
		base, probe int64
		want        bool
	}{{108, 100, true}, {107, 100, false}, {100, 120, false}, {100, 250000001, false}} {
		got := poll.ProbeDirectWindows([]int64{tc.base, tc.probe})
		if !got[0] || got[1] != tc.want {
			t.Fatalf("window %+v: %v", tc, got)
		}
	}
	seq := []int64{125, 100}
	for range 16 {
		seq = append(seq, 100)
	}
	seq = append(seq, 100, 100, 300000000)
	widths := poll.ProbeDirectWindows(seq)
	for i, four := range widths {
		if four != (i < 18) {
			t.Fatalf("hold or reversion at %d: %v", i, widths)
		}
	}
}

func TestIOUringLifecycle(t *testing.T) {
	if os.Getenv("GO_TEST_URING") != "required" || os.Getenv("GOIOURING") != "1" || poll.ConfiguredRingLimit() != 1 {
		t.Skip("requires one forced ring")
	}
	file := t.TempDir() + "/cycle"
	if err := os.WriteFile(file, bytes.Repeat([]byte{7}, 4096), 0600); err != nil {
		t.Fatal(err)
	}
	for i := range 24 {
		f, err := os.OpenFile(file, syscall.O_DIRECT|os.O_RDONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		b := directBlock()
		if _, err = f.ReadAt(b, 0); err != nil || b[0] != 7 {
			t.Fatalf("read: %v", err)
		}
		if n, err := poll.RingCompletions(); err != nil || n != 1 {
			t.Fatalf("generation %d: %d %v", i, n, err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
		if !poll.CheckDirectIdle() {
			t.Fatalf("pool still live after generation %d", i)
		}
	}
}

func TestIOUringQueuedClose(t *testing.T) {
	if os.Getenv("GO_TEST_URING") != "required" || os.Getenv("GOIOURING") != "1" || poll.ConfiguredRingLimit() != 1 {
		t.Skip("requires one forced ring")
	}
	file := t.TempDir() + "/queued"
	if err := os.WriteFile(file, bytes.Repeat([]byte{5}, 4096), 0600); err != nil {
		t.Fatal(err)
	}
	owner, err := os.OpenFile(file, syscall.O_DIRECT|os.O_RDONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	release, err := poll.ReserveRingSlots()
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	for _, write := range []bool{false, true} {
		raw, err := syscall.Open(file, syscall.O_DIRECT|syscall.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		fd := &poll.FD{Sysfd: raw, ZeroReadIsEOF: true}
		if err := fd.Init("file", false); err != nil {
			t.Fatal(err)
		}
		fd.InitDirect(syscall.O_DIRECT)
		done := make(chan error, 1)
		go func() {
			b := directBlock()
			var err error
			if write {
				_, err = fd.Pwrite(b, 0)
			} else {
				_, err = fd.Pread(b, 0)
			}
			done <- err
		}()
		deadline := time.Now().Add(2 * time.Second)
		for !poll.HasDirectRef(fd) {
			if time.Now().After(deadline) {
				t.Fatal("caller did not obtain FD reference")
			}
			runtime.Gosched()
		}
		if err := fd.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if !errors.Is(err, poll.ErrFileClosing) {
				t.Fatalf("queued close: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("caller stuck waiting for a slot after Close")
		}
	}
	if n, err := poll.RingCompletions(); n != 0 || err != nil {
		t.Fatalf("unexpected submitted calls %d %v", n, err)
	}
	if got, err := os.ReadFile(file); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{5}, 4096)) {
		t.Fatal("canceled write changed the file")
	}
}

func TestIOUringNotificationLoss(t *testing.T) {
	if os.Getenv("GO_TEST_URING") != "required" || os.Getenv("GOIOURING") != "1" || poll.ConfiguredRingLimit() != 1 {
		t.Skip("requires one forced ring")
	}
	file := t.TempDir() + "/event"
	f, err := os.OpenFile(file, os.O_CREATE|syscall.O_DIRECT|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b := directBlock()
	b[0] = 42
	if _, err = f.WriteAt(b, 0); err != nil {
		t.Fatal(err)
	}
	disabled, err := poll.BreakNotification()
	if err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(2 * time.Second)
	for !disabled() {
		if time.Now().After(until) {
			t.Fatal("notification failure did not disable ring")
		}
		runtime.Gosched()
	}
	clear(b)
	if n, err := f.ReadAt(b, 0); err != nil || n != 4096 || b[0] != 42 {
		t.Fatalf("read after notification loss: %d %v", n, err)
	}
	if n, err := poll.RingCompletions(); n != 1 || err != nil {
		t.Fatalf("unexpected completion after disable: %d %v", n, err)
	}
}

// Linux exposes MADV_DONTFORK as the dc flag in /proc/self/smaps.
// Check the entire registered region without forking during direct I/O.
func TestIOUringBufferInheritance(t *testing.T) {
	if os.Getenv("GO_TEST_URING") != "required" || poll.ConfiguredRingLimit() == 0 {
		t.Skip("requires strict ring mode")
	}
	f, err := os.OpenFile(t.TempDir()+"/data", os.O_CREATE|os.O_RDWR|syscall.O_DIRECT, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	start, end, err := poll.RingBufferRange()
	if err != nil {
		t.Fatal(err)
	}
	smaps, err := os.ReadFile("/proc/self/smaps")
	if err != nil {
		t.Skipf("cannot inspect mappings: %v", err)
	}
	var lo, hi uintptr
	for line := range strings.SplitSeq(string(smaps), "\n") {
		if strings.HasPrefix(line, "VmFlags:") && lo <= start && start < hi {
			if !slices.Contains(strings.Fields(line), "dc") {
				t.Fatalf("registered memory at %#x is inherited: %s", start, line)
			}
			if hi >= end {
				return
			}
			start = hi
		} else if addr, _, ok := strings.Cut(line, " "); ok && strings.Contains(addr, "-") {
			if _, err := fmt.Sscanf(addr, "%x-%x", &lo, &hi); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Fatalf("no mapping flags for registered memory at %#x", start)
}

// A late environment change must not change the submission strategy
// when another ring is initialized or the pool is reopened.
func TestIOUringIssuer(t *testing.T) {
	if os.Getenv("GO_TEST_URING") != "required" || poll.ConfiguredRingLimit() == 0 {
		t.Skip("requires strict ring mode")
	}
	want := os.Getenv("GOIOURINGISSUER") == "thread" || !unix.KernelVersionGE(6, 2)
	if want {
		t.Setenv("GOIOURINGISSUER", "")
	} else {
		t.Setenv("GOIOURINGISSUER", "thread")
	}
	f, err := os.OpenFile(t.TempDir()+"/data", os.O_CREATE|os.O_RDWR|syscall.O_DIRECT, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got, err := poll.RingUsesThread()
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("dedicated issuer = %v, want %v", got, want)
	}
}
