/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package gocql

import "sync/atomic"

const (
	// bufferSizerWeight is the inverse weight of each new sample in a
	// bufferSizer's moving average: a frame moves it 1/8 of the way, so it
	// takes roughly eight frames to follow a change in workload.
	bufferSizerWeight = 8

	// oversizedFactor is how far above the moving average a reusable buffer's
	// capacity may be before it is replaced by a smaller one.
	oversizedFactor = 2
)

// bufferSizer tracks an exponentially weighted moving average of how many
// bytes recent frames needed from a reusable buffer. Reusable buffers consult
// it so that one unusually large frame does not leave a buffer at its peak
// size for the rest of the connection's life.
//
// It averages demand (bytes needed), not buffer capacity: averaging
// capacities would feed each shrink decision back into the next one and keep
// an inflated buffer inflated. It is safe for concurrent use.
type bufferSizer struct {
	avg atomic.Int64
}

// observe records that a frame needed n bytes and returns the updated
// average, which is never less than defaultBufSize. The first sample seeds the
// average, so a steady workload does not shrink its buffers while the average
// warms up.
func (s *bufferSizer) observe(n int) int {
	for {
		old := s.avg.Load()
		next := int64(n)
		if old != 0 {
			next = old + (next-old)/bufferSizerWeight
		}
		if s.avg.CompareAndSwap(old, next) {
			if next < defaultBufSize {
				return defaultBufSize
			}
			return int(next)
		}
	}
}

// oversized reports whether a buffer of capacity c is too large to keep given
// the moving average avg returned by observe.
func oversized(c, avg int) bool {
	return c > oversizedFactor*avg
}

// scratchBuffer is a byte buffer reused from one frame to the next by a
// single goroutine.
type scratchBuffer struct {
	buf   []byte
	sizes bufferSizer
}

// get returns a buffer of length n that is valid until the next call. It
// reuses the previous buffer unless that is too small or, judged by recent
// demand, too large. A buffer that is too small is replaced by one sized for
// recent demand; one that is too large by one of exactly n bytes. A nil
// *scratchBuffer returns a new buffer every time.
func (s *scratchBuffer) get(n int) []byte {
	if s == nil {
		return make([]byte, n)
	}
	avg := s.sizes.observe(n)
	switch c := cap(s.buf); {
	case c < n:
		size := avg
		if size < n {
			size = n
		}
		s.buf = make([]byte, size)
	case oversized(c, avg):
		s.buf = make([]byte, n)
	}
	return s.buf[:n]
}
