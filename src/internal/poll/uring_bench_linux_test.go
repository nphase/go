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

func processCPU(b *testing.B) int64 {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		b.Fatal(err)
	}
	return u.Utime.Nano() + u.Stime.Nano()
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
	for _, depth := range []int{1, 8, 16, 32, 64, 128, 256} {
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
			writes := make([]int, count)
			// Sample every read for short tests, bounding long runs to about
			// one million timings. Use worker-local slices to avoid contention.
			stride := 1 + (b.N-1)/(1<<20)
			timings := make([][]time.Duration, count)
			writeSamples := make([][]bool, count)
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
					ready.Done()
					<-start
					for j := i; j < b.N; j += count {
						offset := int64((r.Uint64N(perWorker)*uint64(count) + uint64(i)) * 4096)
						isWrite := mode == "write" || mode == "mixed" && r.Uint64N(10) < 3
						sample := (j/count)%stride == 0
						var t time.Time
						if sample {
							t = time.Now()
						}
						var n int
						var err error
						if isWrite {
							n, err = f.WriteAt(wbuf, offset)
							nw++
						} else {
							n, err = f.ReadAt(buf, offset)
						}
						if n != 4096 || err != nil {
							b.Errorf("I/O: %d %v", n, err)
							return
						}
						if sample {
							lat = append(lat, time.Since(t))
							directions = append(directions, isWrite)
						}
					}
					writes[i] = nw
					timings[i] = lat
					writeSamples[i] = directions
				})
			}
			ready.Wait()
			b.SetBytes(4096)
			cpu := processCPU(b)
			b.ResetTimer()
			close(start)
			wg.Wait()
			b.StopTimer()
			b.ReportMetric(float64(processCPU(b)-cpu)/float64(b.N), "cpu-ns/op")
			samples := slices.Concat(timings...)
			if len(samples) == 0 {
				b.Fatal("no successful reads")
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
