//go:build (all || unit) && !((amd64 || arm64) && !noasm && gc)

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
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestCompressLongMatchesKeepsStackBounded checks that, on the builds that
// encode with golang/snappy (encode_other.go), the stack a compressing
// goroutine needs does not grow with the length of a match. s2's pure Go
// encoders would need about twice the input size: 32 MiB here.
func TestCompressLongMatchesKeepsStackBounded(t *testing.T) {
	// A collection would shrink the stack being measured.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))

	src := make([]byte, 16<<20)
	release := make(chan struct{})
	compressed := make(chan error)
	before := stackBytes()
	go func() {
		_, err := SnappyCompressor{}.AppendCompressedWithLength(nil, src)
		compressed <- err
		<-release
	}()
	assert.NoError(t, <-compressed)
	growth := stackBytes() - before
	close(release)

	assert.Less(t, growth, uint64(1<<20), "stack bytes after compressing 16 MiB of zeros")
}
