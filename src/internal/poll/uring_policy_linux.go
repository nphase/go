// Copyright 2026 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build goexperiment.iouring && linux && (amd64 || arm64) && !race && !asan && !msan

package poll

import (
	"internal/strconv"
	"internal/stringslite"
	"syscall"
)

// GOIOURING is experimental and read once during package initialization.
// A single policy applies to both directions. Separate policies use
// read=...,write=... in either order. Unspecified directions use auto.
// Invalid settings disable both directions to avoid unexpected ring use.
var (
	directSetting, _                = syscall.Getenv("GOIOURING")
	feedbackMode                    = directSetting == "learn"
	uringDepth, depthValid          = loadRingDepth()
	directConfig, directConfigValid = loadDirectConfig()

	// Rings are initialized lazily, sometimes long after the first open.
	// Use a single issuer policy across rings and pool generations.
	forceThreadIssuer = func() bool {
		s, _ := syscall.Getenv("GOIOURINGISSUER")
		return s == "thread"
	}()
)

// Every allowed size is a power of two. Validate before allocating
// slots, mapping rings, or registering buffers.
func parseRingDepth(s string) (uint32, bool) {
	switch s {
	case "", "32":
		return 32, true
	case "8":
		return 8, true
	case "16":
		return 16, true
	case "64":
		return 64, true
	case "128":
		return 128, true
	case "256":
		return 256, true
	}
	return 32, false
}
func loadRingDepth() (uint32, bool) {
	s, _ := syscall.Getenv("GOIOURINGDEPTH")
	if s == "" && feedbackMode {
		return 128, true
	}
	return parseRingDepth(s)
}

type directPolicies struct{ read, write ringPolicy }

// Each positive entry is the first in-flight count using 1, 2 or 4 rings.
// Zero disables that level. All-zero policies use ordinary positional I/O.
type ringPolicy struct{ one, two, four int32 }

func (p ringPolicy) width(n int32) uint32 {
	switch {
	case p.one == 0 || n < p.one:
		return 0
	case p.two == 0 || n < p.two:
		return 1
	case p.four == 0 || n < p.four:
		return 2
	default:
		return 4
	}
}

func loadDirectConfig() (directPolicies, bool) {
	if !depthValid {
		return directPolicies{}, false
	}
	return parseDirectConfig(directSetting)
}

func parseDirectConfig(s string) (directPolicies, bool) {
	auto := ringPolicy{9, 25, 49}
	if s == "learn" {
		p := ringPolicy{17, 17, 49}
		return directPolicies{p, p}, true
	}
	if s == "" {
		return directPolicies{auto, auto}, true
	}
	if stringslite.IndexByte(s, '=') < 0 {
		p, ok := parseRingPolicy(s, auto)
		return directPolicies{p, p}, ok
	}
	cfg := directPolicies{auto, auto}
	var read, write bool
	for {
		field, rest, more := stringslite.Cut(s, ",")
		key, value, found := stringslite.Cut(field, "=")
		p, ok := parseRingPolicy(value, auto)
		if !found || !ok {
			return directPolicies{}, false
		}
		switch {
		case key == "read" && !read:
			cfg.read, read = p, true
		case key == "write" && !write:
			cfg.write, write = p, true
		default:
			return directPolicies{}, false
		}
		if !more {
			return cfg, true
		}
		s = rest
	}
}

func parseRingPolicy(s string, auto ringPolicy) (ringPolicy, bool) {
	switch s {
	case "off":
		return ringPolicy{}, true
	case "auto":
		return auto, true
	case "1":
		return ringPolicy{1, 0, 0}, true
	case "2":
		return ringPolicy{1, 1, 0}, true
	case "4":
		return ringPolicy{1, 1, 1}, true
	}
	var limits [3]int32
	for i := range limits {
		part, rest, more := stringslite.Cut(s, ":")
		n, err := strconv.ParseUint(part, 10, 31)
		if err != nil || n == 0 || more != (i < 2) || i > 0 && int32(n) <= limits[i-1] {
			return ringPolicy{}, false
		}
		limits[i] = int32(n)
		s = rest
	}
	return ringPolicy{limits[0], limits[1], limits[2]}, true
}
