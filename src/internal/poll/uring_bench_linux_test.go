// Copyright 2026 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64)

package poll_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

// Set by the experimental build so a fallback cannot masquerade as ring throughput.
var ringCompletions func() (uint32, error)
var ringEnters func() uint64
var directSyncs func() uint64
var ringHeads func() [4]uint32

func processUsage(b *testing.B) syscall.Rusage {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		b.Fatal(err)
	}
	return u
}

// Keep the number of callers fixed across backends. A positive limit
// bounds concurrent file calls, including ordinary blocking syscalls.
// A positive rate spaces requests on a common schedule. Late workers
// catch up without skipping requests or resetting the clock.
func benchSetting(b *testing.B, key string, max int) int {
	s := os.Getenv(key)
	if s == "" {
		return 0
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > max {
		b.Fatalf("%s must be between 0 and %d", key, max)
	}
	return n
}

func scheduledOffset(j, rate int) time.Duration {
	return time.Duration(j) * time.Second / time.Duration(rate)
}

func TestIOUringSchedule(t *testing.T) {
	// The requests are interleaved by worker, with no accumulated
	// rounding error when the interval is a fraction of a nanosecond.
	for i, want := range []time.Duration{0, 333333333, 666666666, time.Second} {
		if got := scheduledOffset(i, 3); got != want {
			t.Fatalf("offset %d: got %v, want %v", i, got, want)
		}
	}
}

func directBlock() []byte {
	b := make([]byte, 8192)
	i := int(-uintptr(unsafe.Pointer(&b[0])) & 4095)
	return b[i : i+4096]
}

// BenchmarkDirectReadAt is always read-only. Overwrites require an
// explicitly opted-in, separate scratch path under the test temp directory.
func BenchmarkDirectReadAt(b *testing.B) {
	benchIO(b, "read")
}
func BenchmarkScratchIO(b *testing.B) {
	mode := os.Getenv("GO_URING_WORKLOAD")
	if mode != "mixed" && mode != "write" {
		b.Skip("select a scratch workload")
	}
	benchIO(b, mode)
}
func benchIO(b *testing.B, mode string) {
	path := os.Getenv("GO_URING_BENCH_FILE")
	flags := syscall.O_DIRECT | os.O_RDONLY
	if mode != "read" {
		scratch := os.Getenv("GO_URING_SCRATCH")
		if scratch == "" || scratch != os.TempDir() || os.Getenv("GO_URING_OVERWRITE") != "disposable" {
			b.Skip("scratch overwrites disabled")
		}
		path = scratch + "/uring-disposable.data"
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || info.Sys().(*syscall.Stat_t).Nlink != 1 {
			b.Fatal("expected a disposable regular file")
		}
		flags = syscall.O_DIRECT | syscall.O_RDWR | syscall.O_NOFOLLOW
	}
	if path == "" {
		b.Skip("set GO_URING_BENCH_FILE to a populated test file")
	}
	f, err := os.OpenFile(path, flags, 0)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		b.Fatal(err)
	}
	blocks := uint64(info.Size() / 4096)
	if !info.Mode().IsRegular() || blocks == 0 {
		b.Fatal("expected a regular file of at least 4096 bytes")
	}
	limit := benchSetting(b, "GO_URING_BENCH_LIMIT", 256)
	rate := benchSetting(b, "GO_URING_BENCH_IOPS", 1000000000)
	workers := []int{1, 8, 16, 32, 64, 128, 256}
	if n := benchSetting(b, "GO_URING_BENCH_WORKERS", 256); n > 0 {
		workers = []int{n}
	}
	for _, depth := range workers {
		b.Run(fmt.Sprintf("workers=%d", depth), func(b *testing.B) {
			var before uint32
			if ringCompletions != nil {
				start, err := ringCompletions()
				if err != nil {
					b.Fatal("ring unavailable:", err)
				}
				before = start
			}
			var enters uint64
			if ringEnters != nil {
				enters = ringEnters()
			}
			var startSync uint64
			if directSyncs != nil {
				startSync = directSyncs()
			}
			var startHeads [4]uint32
			if ringHeads != nil {
				startHeads = ringHeads()
			}
			count := min(depth, b.N)
			if blocks < uint64(count) {
				b.Fatal("need at least one block per worker")
			}
			var gate chan struct{}
			if limit > 0 {
				gate = make(chan struct{}, limit)
			}
			var epoch time.Time
			writes := make([]int, count)
			// Sample every operation for short tests, bounding long runs to about
			// one million timings. Use worker-local slices to avoid contention.
			stride := 1 + (b.N-1)/(1<<20)
			timings := make([][]time.Duration, count)
			writeSamples := make([][]bool, count)
			waits := make([][]time.Duration, count)
			calls := make([][]time.Duration, count)
			var wg, ready sync.WaitGroup
			ready.Add(count)
			start := make(chan struct{})
			for i := range count {
				wg.Go(func() {
					r := rand.New(rand.NewPCG(uint64(i), 7))
					buf := directBlock()
					wbuf := directBlock()
					seed := rand.New(rand.NewPCG(uint64(i), 42))
					for k := range wbuf {
						wbuf[k] = byte(seed.Uint32())
					}
					nw := 0
					// Stride by worker count, preventing overlap in mixed workloads.
					perWorker := blocks / uint64(count)
					lat := make([]time.Duration, 0, 1+(b.N-1)/count/stride)
					directions := make([]bool, 0, cap(lat))
					var waitTimes, callTimes []time.Duration
					if limit > 0 || rate > 0 {
						waitTimes = make([]time.Duration, 0, cap(lat))
						callTimes = make([]time.Duration, 0, cap(lat))
					}
					ready.Done()
					<-start
					for j := i; j < b.N; j += count {
						offset := int64((r.Uint64N(perWorker)*uint64(count) + uint64(i)) * 4096)
						isWrite := mode == "write" || mode == "mixed" && r.Uint64N(10) < 3
						sample := (j/count)%stride == 0
						var t, admitted time.Time
						if rate > 0 {
							t = epoch.Add(scheduledOffset(j, rate))
							if delay := time.Until(t); delay > 0 {
								time.Sleep(delay)
							}
						} else if sample {
							t = time.Now()
						}
						if gate != nil {
							gate <- struct{}{}
						}
						if sample && (limit > 0 || rate > 0) {
							admitted = time.Now()
						}
						var n int
						var err error
						if isWrite {
							n, err = f.WriteAt(wbuf, offset)
							nw++
						} else {
							n, err = f.ReadAt(buf, offset)
						}
						var elapsed time.Duration
						if sample {
							elapsed = time.Since(t)
						}
						if gate != nil {
							<-gate
						}
						if n != 4096 || err != nil {
							b.Errorf("I/O: %d %v", n, err)
							return
						}
						if sample {
							lat = append(lat, elapsed)
							if limit > 0 || rate > 0 {
								wait := admitted.Sub(t)
								waitTimes = append(waitTimes, wait)
								callTimes = append(callTimes, elapsed-wait)
							}
							directions = append(directions, isWrite)
						}
					}
					writes[i] = nw
					waits[i], calls[i] = waitTimes, callTimes
					timings[i] = lat
					writeSamples[i] = directions
				})
			}
			ready.Wait()
			b.SetBytes(4096)
			beforeUsage := processUsage(b)
			b.ResetTimer()
			epoch = time.Now()
			close(start)
			wg.Wait()
			b.StopTimer()
			afterUsage := processUsage(b)
			cpu := afterUsage.Utime.Nano() - beforeUsage.Utime.Nano() + afterUsage.Stime.Nano() - beforeUsage.Stime.Nano()
			b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
			switches := afterUsage.Nvcsw - beforeUsage.Nvcsw + afterUsage.Nivcsw - beforeUsage.Nivcsw
			b.ReportMetric(float64(switches)/float64(b.N), "ctxsw/op")
			if limit > 0 || rate > 0 {
				for label, group := range map[string][]time.Duration{"wait": slices.Concat(waits...), "call": slices.Concat(calls...)} {
					slices.Sort(group)
					b.ReportMetric(float64(group[(len(group)*99-1)/100])/1e3, label+"-p99-us")
				}
			}
			samples := slices.Concat(timings...)
			if len(samples) == 0 {
				b.Fatal("no successful operations")
			}
			if mode == "mixed" {
				var reads, writes []time.Duration
				for i, worker := range timings {
					for j, dt := range worker {
						if writeSamples[i][j] {
							writes = append(writes, dt)
						} else {
							reads = append(reads, dt)
						}
					}
				}
				for label, group := range map[string][]time.Duration{"read-p99-us": reads, "write-p99-us": writes} {
					if len(group) > 0 {
						slices.Sort(group)
						b.ReportMetric(float64(group[(len(group)*99-1)/100])/1e3, label)
					}
				}
			}
			slices.Sort(samples)
			b.ReportMetric(float64(samples[(len(samples)*999-1)/1000])/1e3, "p999-us")
			for _, q := range []int{50, 99} {
				b.ReportMetric(float64(samples[(len(samples)*q-1)/100])/1e3, fmt.Sprintf("p%d-us", q))
			}
			totalWrites := 0
			for _, nw := range writes {
				totalWrites += nw
			}
			b.ReportMetric(float64(totalWrites)*100/float64(b.N), "write-pct")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "IOPS")
			if ringCompletions != nil {
				after, err := ringCompletions()
				cq := uint64(after - before)
				syncN := uint64(0)
				if directSyncs != nil {
					syncN = directSyncs() - startSync
				}
				if err != nil || cq+syncN != uint64(b.N) {
					b.Fatalf("got %d CQEs and %d intentional sync calls for %d ops: %v", cq, syncN, b.N, err)
				}
				b.ReportMetric(float64(cq)*100/float64(b.N), "ring-pct")
				if ringHeads != nil {
					end := ringHeads()
					upper := uint64(end[2]-startHeads[2]) + uint64(end[3]-startHeads[3])
					b.ReportMetric(100*float64(upper)/float64(b.N), "upper-pct")
				}
				if ringEnters != nil && cq > 0 {
					calls := ringEnters() - enters
					if calls == 0 {
						b.Fatal("no submissions")
					}
					b.ReportMetric(float64(cq)/float64(calls), "ops/enter")
				}
			}
			if totalWrites > 0 {
				if err := f.Sync(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
