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
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package snappy

import (
	"bytes"
	"encoding/binary"
	"runtime"
	"runtime/metrics"
	"testing"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/s2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testPayloads spans the input lengths at which the encoder switches to a
// larger hash table.
var testPayloads = []struct {
	name string
	data []byte
}{
	{name: "empty"},
	{name: "short", data: []byte("My Test String")},
	{name: "100B", data: queries(100)},
	{name: "1KiB", data: queries(1 << 10)},
	{name: "8KiB", data: queries(8 << 10)},
	{name: "20KiB", data: queries(20 << 10)},
	{name: "100KiB", data: queries(100 << 10)},
	{name: "far-matches", data: farMatches()},
}

// queries returns n bytes of repeated CQL.
func queries(n int) []byte {
	const q = "SELECT * FROM ks.tbl WHERE id = ?; "
	return bytes.Repeat([]byte(q), n/len(q)+1)[:n]
}

// farMatches returns an incompressible 96 KiB block repeated three times, so
// that its matches lie more than 64 KiB back and need 4-byte copy offsets.
func farMatches() []byte {
	block := make([]byte, 96<<10)
	x := uint32(2463534242)
	for i := range block {
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		block[i] = byte(x)
	}
	return bytes.Repeat(block, 3)
}

func stackBytes() uint64 {
	runtime.Gosched()
	sample := []metrics.Sample{{Name: "/memory/classes/heap/stacks:bytes"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}

func TestSnappyCompressor(t *testing.T) {
	c := SnappyCompressor{}
	assert.Equal(t, "snappy", c.Name())

	for _, p := range testPayloads {
		t.Run(p.name, func(t *testing.T) {
			compressed, err := c.AppendCompressedWithLength(nil, p.data)
			require.NoError(t, err)
			// golang/snappy rejects the S2 extensions, so this checks that the
			// output is the standard snappy block format Cassandra expects.
			decoded, err := snappy.Decode(nil, compressed)
			require.NoError(t, err)
			assert.Equal(t, string(p.data), string(decoded))

			decompressed, err := c.AppendDecompressedWithLength(nil, compressed)
			require.NoError(t, err)
			assert.Equal(t, string(p.data), string(decompressed))
		})
	}
}

func TestSnappyCompressor_DecompressesReferenceEncoding(t *testing.T) {
	// Produced by github.com/golang/snappy: a literal, a copy and a literal.
	compressed := []byte("\x6c\xb0SELECT id, value FROM ks.tbl WHERE id = ?; SE\xc6\x2b\x00\x30 FROM ks.tbl;")
	want := "SELECT id, value FROM ks.tbl WHERE id = ?; SELECT id, value FROM ks.tbl WHERE id = ?; SELECT id FROM ks.tbl;"

	got, err := SnappyCompressor{}.AppendDecompressedWithLength(nil, compressed)
	require.NoError(t, err)
	assert.Equal(t, want, string(got))
}

func TestSnappyCompressor_AppendsToDst(t *testing.T) {
	src := bytes.Repeat([]byte("My Test String "), 8)
	tests := []struct {
		name string
		// dst returns a fresh destination so that subtests do not share buffers.
		dst   func() []byte
		reuse bool
	}{
		{name: "nil dst", dst: func() []byte { return nil }},
		{name: "dst with data and no spare capacity", dst: func() []byte { return []byte("prefix") }},
		{
			name:  "dst with data and enough spare capacity",
			dst:   func() []byte { return append(make([]byte, 0, 512), "prefix"...) },
			reuse: true,
		},
	}

	c := SnappyCompressor{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dst := tt.dst()
			compressed, err := c.AppendCompressedWithLength(dst, src)
			require.NoError(t, err)
			assert.Equal(t, string(dst), string(compressed[:len(dst)]))
			decoded, err := snappy.Decode(nil, compressed[len(dst):])
			require.NoError(t, err)
			assert.Equal(t, string(src), string(decoded))
			if tt.reuse {
				assert.Same(t, &dst[0], &compressed[0])
			}

			dst = tt.dst()
			decompressed, err := c.AppendDecompressedWithLength(dst, compressed[len(dst):])
			require.NoError(t, err)
			assert.Equal(t, string(dst), string(decompressed[:len(dst)]))
			assert.Equal(t, src, decompressed[len(dst):])
			if tt.reuse {
				assert.Same(t, &dst[0], &decompressed[0])
			}
		})
	}
}

func TestSnappyCompressor_AppendDecompressedWithLengthCorrupt(t *testing.T) {
	tests := []struct {
		name string
		src  []byte
	}{
		{"truncated length", []byte{0xff}},
		// A 5-byte block whose first element is a copy missing its offset.
		{"corrupt body", []byte{0x05, 0xff}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := SnappyCompressor{}.AppendDecompressedWithLength([]byte("prefix"), tt.src)
			assert.ErrorIs(t, err, s2.ErrCorrupt)
		})
	}
}

// TestSnappyCompressor_LengthBlockCannotHold decodes a block that states a
// length which a snappy block of its size cannot decode to.
func TestSnappyCompressor_LengthBlockCannotHold(t *testing.T) {
	var c SnappyCompressor
	block := binary.AppendUvarint(nil, 1<<30)
	block = append(block, 1, 2, 3, 4, 5, 6, 7, 8)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := c.AppendDecompressedWithLength(nil, block)
	runtime.ReadMemStats(&after)

	require.ErrorIs(t, err, s2.ErrCorrupt)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "bytes allocated for the stated length")
}

// TestSnappyCompressor_DensestBlock decodes the block that expands by the most
// a snappy block can: a literal byte, then copies of 64 bytes that take 3.
func TestSnappyCompressor_DensestBlock(t *testing.T) {
	const copies = 1024
	original := bytes.Repeat([]byte{'a'}, 1+64*copies)

	block := binary.AppendUvarint(nil, uint64(len(original)))
	block = append(block, 0x00, 'a')
	for i := 0; i < copies; i++ {
		// A copy of 64 bytes from 1 byte back.
		block = append(block, 0xfe, 0x01, 0x00)
	}

	var c SnappyCompressor
	decoded, err := c.AppendDecompressedWithLength(nil, block)
	require.NoError(t, err)
	require.Equal(t, original, decoded)
}
