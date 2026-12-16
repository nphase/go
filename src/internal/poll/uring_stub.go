// Copyright 2026 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build (unix || (js && wasm) || wasip1) && (!goexperiment.iouring || !linux || (!amd64 && !arm64) || race || asan || msan)

package poll

func (*FD) InitDirect(int)                                  {}
func (*FD) directIO([]byte, int64, bool) (int, error, bool) { return 0, nil, false }

type directState struct{}

func (*FD) cancelDirect()  {}
func (*FD) releaseDirect() {}
