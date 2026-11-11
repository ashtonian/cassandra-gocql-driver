//go:build (all || unit) && (amd64 || arm64) && !noasm && gc
// +build all unit
// +build amd64 arm64
// +build !noasm
// +build gc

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
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestCompressDoesNotGrowCallerStacks checks that compressing on many
// goroutines, which then stay blocked as queries waiting for a response do,
// does not leave each of them with a large stack. The build constraint matches
// the s2 encoders that keep their hash tables off the stack; its pure Go
// fallback keeps them on the stack.
func TestCompressDoesNotGrowCallerStacks(t *testing.T) {
	// A collection would shrink the stacks being measured.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))

	const goroutines = 200
	for _, p := range testPayloads {
		t.Run(p.name, func(t *testing.T) {
			release := make(chan struct{})
			var compressed, exited sync.WaitGroup
			compressed.Add(goroutines)
			exited.Add(goroutines)

			before := stackBytes()
			for i := 0; i < goroutines; i++ {
				go func() {
					defer exited.Done()
					if _, err := (SnappyCompressor{}).AppendCompressedWithLength(nil, p.data); err != nil {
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

			assert.Less(t, perGoroutine, uint64(16<<10), "stack bytes per blocked goroutine after compressing")
		})
	}
}

func stackBytes() uint64 {
	runtime.Gosched()
	sample := []metrics.Sample{{Name: "/memory/classes/heap/stacks:bytes"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}
