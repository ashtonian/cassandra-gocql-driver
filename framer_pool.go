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

import "sync"

// framerDirection says which buffers a pooled framer reuses.
type framerDirection int

const (
	// responseFramers read frames into readBuffer.
	responseFramers framerDirection = iota
	// requestFramers build frames in buf, compressed and spare.
	requestFramers
)

// framerPool recycles the framers one connection uses in one direction, so
// that their buffers are reused instead of allocated for every frame.
//
// A framer taken from the pool has one owner at a time, and the owner hands
// it back with framer.release once nothing can still reference its buffers.
// A framer that is never released is simply collected.
type framerPool struct {
	direction framerDirection
	// compressor returns the connection's compressor. It is read for every
	// framer handed out: the handshake drops the configured compressor when
	// the server does not support it, after the pool is created.
	compressor func() Compressor
	pool       sync.Pool
	sizes      bufferSizer
}

func newFramerPool(direction framerDirection, compressor func() Compressor, version byte, types *RegisteredTypes) *framerPool {
	p := &framerPool{direction: direction, compressor: compressor}
	p.pool.New = func() any {
		f := newFramer(nil, version, types)
		f.pool = p
		return f
	}
	return p
}

func (p *framerPool) get() *framer {
	f := p.pool.Get().(*framer)
	f.released.Store(false)
	f.compres = p.compressor()
	f.flags = f.defaultFlags()
	return f
}

// put resets f for its next use and returns it to the pool. Buffers far
// larger than recent frames needed are dropped, so that a single large frame
// does not keep every pooled framer at its size; the next frame allocates only
// what it needs.
func (p *framerPool) put(f *framer) {
	avg := p.sizes.observe(f.uncompressedBodySize)
	switch p.direction {
	case responseFramers:
		if oversized(cap(f.readBuffer), avg) {
			f.readBuffer = nil
		}
		f.buf = f.readBuffer[:0]
	case requestFramers:
		if oversized(cap(f.buf), avg) || oversized(cap(f.compressed), avg) || oversized(cap(f.spare), avg) {
			f.buf, f.compressed, f.spare = nil, nil, nil
		}
		f.buf = f.buf[:0]
	}

	f.header = nil
	f.traceID = nil
	f.customPayload = nil
	f.uncompressedBodySize = 0
	p.pool.Put(f)
}
