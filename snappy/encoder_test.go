//go:build all || unit
// +build all unit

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
	"bytes"
	"fmt"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEncoderPoolMatchesSnappy(t *testing.T) {
	p := newEncoderPool(2, time.Minute)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		src := bytes.Repeat([]byte(fmt.Sprintf("goroutine %d payload; ", g)), 64*(g+1))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if !assert.Equal(t, snappy.Encode(nil, src), p.encode(nil, src)) {
					return
				}
			}
		}()
	}
	wg.Wait()
	assert.LessOrEqual(t, len(p.workers), 2)
}

func TestEncoderPoolWorkersExitWhenIdle(t *testing.T) {
	p := newEncoderPool(4, time.Millisecond)
	p.encode(nil, []byte("payload"))
	require.Eventually(t, func() bool { return len(p.workers) == 0 }, 10*time.Second, time.Millisecond)
}

// TestCompressDoesNotGrowCallerStacks checks that compressing on many
// goroutines, which then stay blocked as queries waiting for a response do,
// does not leave each of them with the 64 KiB stack snappy's encoder needs.
func TestCompressDoesNotGrowCallerStacks(t *testing.T) {
	// A collection would shrink the stacks being measured.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))

	const goroutines = 500
	src := bytes.Repeat([]byte("SELECT * FROM ks.tbl WHERE id = ?; "), 4)
	release := make(chan struct{})
	var compressed, exited sync.WaitGroup
	compressed.Add(goroutines)
	exited.Add(goroutines)

	before := stackBytes()
	for i := 0; i < goroutines; i++ {
		go func() {
			defer exited.Done()
			if _, err := (SnappyCompressor{}).AppendCompressedWithLength(nil, src); err != nil {
				t.Error(err)
			}
			compressed.Done()
			<-release
		}()
	}
	compressed.Wait()
	perGoroutine := (stackBytes() - before) / goroutines
	close(release)
	exited.Wait()

	assert.Less(t, perGoroutine, uint64(32<<10), "stack bytes per blocked goroutine after compressing")
}

func stackBytes() uint64 {
	runtime.Gosched()
	sample := []metrics.Sample{{Name: "/memory/classes/heap/stacks:bytes"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}
