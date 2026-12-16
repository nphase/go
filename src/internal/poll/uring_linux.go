// Copyright 2026 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build goexperiment.iouring && linux && (amd64 || arm64) && !race && !asan && !msan

package poll

import (
	"internal/syscall/unix"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// InitDirect records eligibility at OpenFile time, before publication.
// Never change a caller's buffering or alignment requirements.
func (fd *FD) InitDirect(flags int) {
	if flags&syscall.O_DIRECT == 0 || flags&syscall.O_APPEND != 0 {
		return
	}
	var st syscall.Stat_t
	if syscall.Fstat(fd.Sysfd, &st) != nil || st.Mode&syscall.S_IFMT != syscall.S_IFREG {
		return
	}
	fd.cancel = make(chan struct{})
	if feedbackMode && depthValid {
		fd.tuner = new(directTuner)
	}
	directOwners.Lock()
	directOwners.count++
	directOwners.Unlock()
}

// Linux UAPI: linux/io_uring.h, default SQE and CQE sizes, no SQPOLL.
const (
	uringSetup           = 425
	uringEnter           = 426
	uringRegister        = 427
	uringRegisterEventFD = 4
	uringSingleMmap      = 1
	uringOffSQEs         = 0x10000000
	uringRegisterBuffers = 0
	uringReadFixed       = 4
	uringWriteFixed      = 5
	uringBlock           = 4096
	uringRead            = 22
	uringWrite           = 23
)

type uringParams struct {
	sqEntries, cqEntries, flags, cpu, idle, features, wq uint32
	reserved                                             [3]uint32
	sq                                                   struct {
		head, tail, mask, entries, flags, dropped, array, reserved uint32
		userAddr                                                   uint64
	}
	cq struct {
		head, tail, mask, entries, overflow, cqes, flags, reserved uint32
		userAddr                                                   uint64
	}
}

type uringSQE struct {
	op, flags       uint8
	priority        uint16
	fd              int32
	offset, addr    uint64
	length, rwFlags uint32
	id              uint64
	pad             [24]byte
}

type uringCQE struct {
	id     uint64
	result int32
	flags  uint32
}

type uringSlot struct {
	id   uint64
	done chan int32
	pin  runtime.Pinner
}

type fileRing struct {
	kick, issuerDone               chan struct{}
	fd                             int
	ringMap, entryMap              []byte
	stopping, stopped              chan struct{}
	disabled                       atomic.Bool
	event                          FD
	mu                             sync.Mutex // protects publisher handoff and pending requests
	active                         bool
	fixed                          []byte
	pending                        []uringSQE
	queued                         int
	enters                         uint64
	sqHead, sqTail, cqHead, cqTail *uint32
	sqes                           []uringSQE
	cqes                           []uringCQE
	slots                          []uringSlot
	free                           chan *uringSlot
}

// Each slot belongs to one caller until its CQE has been consumed.
// This bounds inflight work below CQ capacity, including under overload.
var fileRings [4]lazyRing

type lazyRing struct {
	once sync.Once
	ring *fileRing
	err  error
}

func (l *lazyRing) get() (*fileRing, error) {
	l.once.Do(func() { l.ring, l.err = newFileRing() })
	return l.ring, l.err
}

type directState struct {
	cancel chan struct{}
	tuner  *directTuner
}

var directOwners struct {
	sync.Mutex
	count int
}

func (fd *FD) cancelDirect() {
	if fd.cancel != nil {
		close(fd.cancel)
	}
}

// The last destroy runs after all FD references, including waiting and
// submitted operations, have drained. Closing the event FD wakes its
// reader. Join the reaper before unmapping any kernel or buffer memory.
func (fd *FD) releaseDirect() {
	if fd.cancel == nil {
		return
	}
	directOwners.Lock()
	defer directOwners.Unlock()
	directOwners.count--
	if directOwners.count != 0 {
		return
	}
	for i := range fileRings {
		if r := fileRings[i].ring; r != nil {
			close(r.stopping)
			if r.issuerDone != nil {
				<-r.issuerDone
			}
			r.event.Close()
			<-r.stopped
			syscall.Close(r.fd)
			syscall.Munmap(r.entryMap)
			syscall.Munmap(r.ringMap)
			syscall.Munmap(r.fixed)
		}
		fileRings[i] = lazyRing{}
	}
}

var ringSequence atomic.Uint32
var directOutstanding atomic.Int32
var trackDirectLoad = directConfig.read.width(1) != directConfig.read.width(1<<31-1) || directConfig.write.width(1) != directConfig.write.width(1<<31-1)
var directSyncCount atomic.Uint64

// Keep the original shared sequence for identical policies. With different
// widths, alternating reads and writes could otherwise skip half the rings.
var writeSequence atomic.Uint32

func newFileRing() (*fileRing, error) {
	if !unix.KernelVersionGE(6, 1) {
		return nil, syscall.ENOSYS
	}
	var p uringParams
	n, _, errno := syscall.Syscall(uringSetup, uintptr(uringDepth), uintptr(unsafe.Pointer(&p)), 0)
	if errno != 0 {
		return nil, errno
	}
	r := &fileRing{fd: int(n), free: make(chan *uringSlot, uringDepth),
		pending: make([]uringSQE, uringDepth), slots: make([]uringSlot, uringDepth)}
	ok := false
	defer func() {
		if !ok {
			syscall.Close(r.fd)
		}
	}()
	if p.features&uringSingleMmap == 0 || p.sqEntries != uringDepth || p.cqEntries < uringDepth || p.cqEntries&(p.cqEntries-1) != 0 {
		return nil, syscall.ENOTSUP
	}
	size := max(int(p.sq.array)+4*int(p.sqEntries), int(p.cq.cqes)+16*int(p.cqEntries))
	rings, err := syscall.Mmap(r.fd, 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	defer func() {
		if !ok {
			syscall.Munmap(rings)
		}
	}()
	entries, err := syscall.Mmap(r.fd, uringOffSQEs, 64*int(uringDepth), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	defer func() {
		if !ok {
			syscall.Munmap(entries)
		}
	}()
	word := func(off uint32) *uint32 { return (*uint32)(unsafe.Pointer(&rings[off])) }
	r.sqHead, r.sqTail = word(p.sq.head), word(p.sq.tail)
	r.cqHead, r.cqTail = word(p.cq.head), word(p.cq.tail)
	r.sqes = unsafe.Slice((*uringSQE)(unsafe.Pointer(&entries[0])), uringDepth)
	r.cqes = unsafe.Slice((*uringCQE)(unsafe.Pointer(word(p.cq.cqes))), p.cqEntries)
	for i := range r.slots {
		*word(p.sq.array + uint32(i)*4) = uint32(i)
		s := &r.slots[i]
		s.id = uint64(i)
		s.done = make(chan int32, 1)
		r.free <- s
	}

	// A nonblocking eventfd lets the existing epoll backend park the
	// completion goroutine without reserving a waiting OS thread.
	e, _, errno := syscall.Syscall(syscall.SYS_EVENTFD2, 0, syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if errno != 0 {
		return nil, errno
	}
	r.event.Sysfd = int(e)
	if err := r.event.Init("file", true); err != nil {
		syscall.Close(int(e))
		return nil, err
	}
	efd := int32(e)
	_, _, errno = syscall.Syscall6(uringRegister, n, uringRegisterEventFD, uintptr(unsafe.Pointer(&efd)), 1, 0, 0)
	if errno != 0 {
		r.event.Close()
		return nil, errno
	}
	// Index zero covers all slots. Each request addresses its own 4 KiB
	// subrange in the single registered memory region.
	r.fixed, err = syscall.Mmap(-1, 0, uringBlock*int(uringDepth), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_PRIVATE|syscall.MAP_ANON)
	if err != nil {
		r.event.Close()
		return nil, err
	}
	// Linux forbids concurrent fork and direct I/O into private mappings
	// unless the pages are excluded from fork (see open(2)). Only change
	// inheritance on this ring's own memory, never on a caller's buffer.
	if err := syscall.Madvise(r.fixed, syscall.MADV_DONTFORK); err != nil {
		syscall.Munmap(r.fixed)
		r.event.Close()
		return nil, err
	}
	vec := syscall.Iovec{Base: &r.fixed[0], Len: uint64(len(r.fixed))}
	_, _, errno = syscall.Syscall6(uringRegister, n, uringRegisterBuffers, uintptr(unsafe.Pointer(&vec)), 1, 0, 0)
	if errno != 0 {
		syscall.Munmap(r.fixed)
		r.event.Close()
		return nil, errno
	}
	r.ringMap, r.entryMap = rings, entries
	r.stopping, r.stopped = make(chan struct{}), make(chan struct{})
	ok = true
	// Keep one stable submitter per ring on Linux 6.1, where a
	// rotating submitter produced occasional ECANCELED completions.
	// The thread mode can also be exercised on newer kernels.
	issuer, _ := syscall.Getenv("GOIOURINGISSUER")
	if !unix.KernelVersionGE(6, 2) || issuer == "thread" {
		r.kick = make(chan struct{}, 1)
		r.issuerDone = make(chan struct{})
		go r.issue()
	}
	go r.reap()
	return r, nil
}

func (r *fileRing) reap() {
	defer close(r.stopped)
	var buf [8]byte
	for {
		if !r.disabled.Load() {
			if _, err := r.event.Read(buf[:]); err != nil {
				// Do not release a submitted buffer on notification failure.
				// Stop new submissions and drain the mapped CQ until last close.
				r.disabled.Store(true)
			}
		}
		if r.disabled.Load() {
			select {
			case <-r.stopping:
				return
			default:
			}
			time.Sleep(time.Millisecond)
		}
		// Copy a bounded group before publishing the CQ head. Linux may
		// overwrite freed entries immediately, and each notified caller can
		// reuse its slot. Only the local snapshot survives publication.
		var batch [32]uringCQE
		head := atomic.LoadUint32(r.cqHead)
		mask := uint32(len(r.cqes) - 1)
		for {
			available := atomic.LoadUint32(r.cqTail) - head
			if available == 0 {
				break
			}
			count := min(available, uint32(len(batch)))
			first := copy(batch[:count], r.cqes[head&mask:])
			copy(batch[first:count], r.cqes[:count-uint32(first)])
			head += count
			atomic.StoreUint32(r.cqHead, head)
			for _, c := range batch[:count] {
				r.slots[c.id].done <- c.result
			}
		}
	}
}

// These signals cannot be kernel results: a successful read or write
// returns at most maxRW bytes and Linux errors are in [-4095, -1].
const (
	uringLead     int32 = -1 << 31
	uringFallback int32 = uringLead + 1
)

// submit publishes immediately on an idle ring. While a caller is in
// enter, arrivals join the next batch. Its first waiter inherits the
// publisher role, so no caller has to drain an unbounded stream of work.
// At most one request per slot can be queued, submitted or completing.
func (r *fileRing) submit(sqe uringSQE) int32 {
	done := r.slots[sqe.id].done
	r.mu.Lock()
	r.pending[r.queued] = sqe
	r.queued++
	if r.kick != nil {
		// Exactly one notification per transition from empty to nonempty.
		// The issuer resets queued only after consuming the notification.
		if r.queued == 1 {
			r.kick <- struct{}{}
		}
		r.mu.Unlock()
		return <-done
	}
	if r.active {
		r.mu.Unlock()
		signal := <-done
		if signal != uringLead {
			return signal
		}
		r.mu.Lock()
	}
	r.active = true
	r.publishLocked()

	r.mu.Lock()
	if r.queued == 0 {
		r.active = false
	} else {
		r.slots[r.pending[0].id].done <- uringLead
	}
	r.mu.Unlock()
	return <-done
}

// A dedicated issuer remains on one OS thread for the entire pool
// lifetime. It is joined before eventfd close or any unmapping.
func (r *fileRing) issue() {
	runtime.LockOSThread()
	defer close(r.issuerDone)
	defer runtime.UnlockOSThread()
	for {
		select {
		case <-r.stopping:
			return
		case <-r.kick:
			r.mu.Lock()
			r.publishLocked()
		}
	}
}

// publishLocked takes ownership of r.mu and releases it before enter.
func (r *fileRing) publishLocked() {
	start := atomic.LoadUint32(r.sqTail)
	count := r.queued
	i := copy(r.sqes[start&(uringDepth-1):], r.pending[:count])
	copy(r.sqes, r.pending[i:count])
	r.queued = 0
	r.enters++
	atomic.StoreUint32(r.sqTail, start+uint32(count))
	r.mu.Unlock()

	// There is no SQPOLL thread and only one publisher per ring.
	// Even on EINTR only the shared SQ head determines which requests
	// Linux consumed. A completion may already have recycled a slot.
	syscall.Syscall6(uringEnter, uintptr(r.fd), uintptr(count), 0, 0, 0, 0)
	r.finishBatch(start, uint32(count))

}

// finishBatch retracts only the unconsumed suffix before handing off
// publication. Never inspect a consumed slot: its owner may already be
// queued for another operation. All index arithmetic wraps at 32 bits.
func (r *fileRing) finishBatch(start, count uint32) {
	head := atomic.LoadUint32(r.sqHead)
	consumed := head - start
	if consumed == count {
		return
	}
	if consumed > count {
		panic("internal/poll: invalid io_uring SQ head")
	}
	atomic.StoreUint32(r.sqTail, head)
	for i := consumed; i < count; i++ {
		id := r.sqes[(start+i)&(uringDepth-1)].id
		r.slots[id].done <- uringFallback
	}
}

// The caller holds the FD reference over both submission and completion.
// Return handled=false only when Linux has not consumed the operation.
func (fd *FD) directIO(p []byte, off int64, write bool) (n int, err error, handled bool) {
	if fd.cancel == nil || len(p) == 0 || off < 0 || len(p) > maxRW {
		return 0, nil, false
	}
	// Include synchronous operations in the load estimate, preserving the
	// original process-wide definition of concurrency.
	policy := directConfig.read
	if write {
		policy = directConfig.write
	}
	// Fixed policies never inspect the global load, so avoid two
	// contended atomic updates when both directions are fixed.
	load := int32(1)
	if trackDirectLoad && fd.tuner == nil {
		load = directOutstanding.Add(1)
		defer directOutstanding.Add(-1)
	}
	width := policy.width(load)
	if fd.tuner != nil {
		local := fd.tuner.load.Add(1)
		defer fd.tuner.load.Add(-1)
		width = fd.tuner.width(local)
	}
	if width == 0 {
		directSyncCount.Add(1)
		if write {
			n, err = syscall.Pwrite(fd.Sysfd, p, off)
		} else {
			n, err = syscall.Pread(fd.Sysfd, p, off)
		}
		return n, err, true
	}
	seq := &ringSequence
	if write && directConfig.write != directConfig.read {
		seq = &writeSequence
	}
	r, err := fileRings[seq.Add(1)&(width-1)].get()
	if err != nil {
		return 0, nil, false
	}
	if r.disabled.Load() {
		return 0, nil, false
	}
	var s *uringSlot
	select {
	case <-fd.cancel:
		return 0, errClosing(true), true
	case s = <-r.free:
	}
	defer func() { r.free <- s }()
	// Close and a free slot may both be ready. Only queued calls may be
	// canceled. After submit owns the buffer we must wait for completion.
	select {
	case <-fd.cancel:
		return 0, errClosing(true), true
	default:
	}
	if r.disabled.Load() {
		return 0, nil, false
	}
	op := uint8(uringRead)
	buf := p
	fixed := len(p) == uringBlock && uintptr(unsafe.Pointer(&p[0]))%uringBlock == 0 && off%uringBlock == 0
	if fixed {
		buf = r.fixed[s.id*uringBlock : (s.id+1)*uringBlock]
		op = uringReadFixed
		if write {
			op = uringWriteFixed
			copy(buf, p)
		}
	} else {
		s.pin.Pin(&p[0])
		defer s.pin.Unpin()
		if write {
			op = uringWrite
		}
	}
	sqe := uringSQE{
		op: op, fd: int32(fd.Sysfd), offset: uint64(off),
		addr:   uint64(uintptr(unsafe.Pointer(&buf[0]))),
		length: uint32(len(p)), id: s.id,
	}
	res := r.submit(sqe)
	if res == uringFallback {
		return 0, nil, false
	}

	if res < 0 {
		return 0, syscall.Errno(-res), true
	}
	if fd.tuner != nil && fd.tuner.load.Load() >= 49 && int(res) == len(p) {
		fd.tuner.completed(width)
	}
	if fixed && !write {
		copy(p, buf[:res])
	}
	return int(res), nil, true
}
