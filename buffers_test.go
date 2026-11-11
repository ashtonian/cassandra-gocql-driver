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

package gocql

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestBufferSizer(t *testing.T) {
	tests := []struct {
		name    string
		samples []int
		want    int
	}{
		{name: "first sample seeds the average", samples: []int{10_000}, want: 10_000},
		{name: "steady demand keeps the average", samples: []int{4096, 4096, 4096}, want: 4096},
		{name: "a new sample moves it an eighth of the way", samples: []int{8000, 16000}, want: 9000},
		{name: "never below defaultBufSize", samples: []int{1, 1, 1}, want: defaultBufSize},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var s bufferSizer
			var got int
			for _, n := range tt.samples {
				got = s.observe(n)
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestScratchBuffer(t *testing.T) {
	t.Run("reuses its buffer for steady demand", func(t *testing.T) {
		var s scratchBuffer
		first := s.get(1000)
		second := s.get(1000)
		assert.Len(t, second, 1000)
		assert.Same(t, &first[0], &second[0])
	})

	t.Run("grows for a larger frame", func(t *testing.T) {
		var s scratchBuffer
		s.get(100)
		assert.Len(t, s.get(5000), 5000)
	})

	t.Run("shrinks back after an unusually large frame", func(t *testing.T) {
		var s scratchBuffer
		for i := 0; i < 4; i++ {
			s.get(1 << 10)
		}
		s.get(4 << 20)
		assert.GreaterOrEqual(t, cap(s.buf), 4<<20)
		for i := 0; i < 64; i++ {
			s.get(1 << 10)
		}
		assert.Less(t, cap(s.buf), 64<<10)
	})

	t.Run("nil returns a new buffer", func(t *testing.T) {
		var s *scratchBuffer
		assert.Len(t, s.get(10), 10)
	})
}

// TestScratchBufferShrinksToDemand checks that a scratch buffer far larger
// than recent demand is replaced by one of exactly the size asked for.
func TestScratchBufferShrinksToDemand(t *testing.T) {
	var s scratchBuffer
	for i := 0; i < 8; i++ {
		s.get(1 << 10)
	}
	s.get(8 << 20)
	assert.Len(t, s.get(1<<10), 1<<10)
	assert.Equal(t, 1<<10, cap(s.buf))
}
