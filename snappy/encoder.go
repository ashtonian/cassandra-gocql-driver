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

package snappy

import (
	"runtime"
	"sync"
	"time"

	"github.com/golang/snappy"
)

// encoderIdleTimeout is how long an encoder goroutine waits for work before
// it exits.
const encoderIdleTimeout = time.Second

// encoders runs every snappy encoding of this package.
var encoders = newEncoderPool(runtime.GOMAXPROCS(0), encoderIdleTimeout)

// encoderPool runs snappy.Encode on a bounded set of goroutines.
//
// golang/snappy's encoder keeps its 32 KiB hash table in its stack frame, in
// the assembly and the pure Go versions alike, so a goroutine that calls it
// grows its stack to 64 KiB and keeps that until a garbage collection shrinks
// it. The driver compresses each request on the goroutine that issues it,
// which then waits for the response: with 20,000 queries in flight that is
// about 1.3 GiB of stacks. Encoding on a few dedicated goroutines confines the
// large stacks to them.
//
// Workers start on demand, at most one per allowed concurrent encoding, and
// exit after being idle for a while, so an unused pool leaves no goroutines
// behind.
type encoderPool struct {
	// jobs hands a job to an idle worker. It is unbuffered, so a send only
	// succeeds when a worker is waiting for one.
	jobs chan *encodeJob
	// workers holds one token per running worker; its capacity bounds them.
	workers chan struct{}
	idle    time.Duration
	free    sync.Pool
}

type encodeJob struct {
	dst, src []byte
	done     chan []byte
}

func newEncoderPool(maxWorkers int, idle time.Duration) *encoderPool {
	p := &encoderPool{
		jobs:    make(chan *encodeJob),
		workers: make(chan struct{}, maxWorkers),
		idle:    idle,
	}
	p.free.New = func() any { return &encodeJob{done: make(chan []byte, 1)} }
	return p
}

// encode returns snappy.Encode(dst, src), computed on one of the pool's
// workers.
func (p *encoderPool) encode(dst, src []byte) []byte {
	job := p.free.Get().(*encodeJob)
	job.dst, job.src = dst, src

	select {
	case p.jobs <- job:
	default:
		// No worker is idle: start one if the pool has room, otherwise wait
		// for a busy one to finish.
		select {
		case p.workers <- struct{}{}:
			go p.work(job)
		case p.jobs <- job:
		}
	}

	encoded := <-job.done
	job.dst, job.src = nil, nil
	p.free.Put(job)
	return encoded
}

func (p *encoderPool) work(job *encodeJob) {
	defer func() { <-p.workers }()
	idle := time.NewTimer(p.idle)
	defer idle.Stop()
	for {
		job.done <- snappy.Encode(job.dst, job.src)

		// Reset without draining, which behaves the same under every Go
		// timer semantics: at worst a stale expiry makes this worker exit
		// early, and a new one starts when work arrives.
		idle.Reset(p.idle)
		select {
		case job = <-p.jobs:
		case <-idle.C:
			return
		}
	}
}
