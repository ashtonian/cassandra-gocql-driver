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
 * Copyright (c) 2012, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package snappy

import "github.com/golang/snappy"

// SnappyCompressor implements the Compressor interface and can be used to
// compress incoming and outgoing frames. The snappy compression algorithm
// aims for very high speeds and reasonable compression.
//
// Compression runs on up to GOMAXPROCS goroutines owned by this package,
// which start when needed and exit when idle, rather than on the goroutine
// that sends the request: the snappy encoder needs a 64 KiB stack, which every
// goroutine with a request in flight would otherwise keep.
type SnappyCompressor struct{}

func (s SnappyCompressor) Name() string {
	return "snappy"
}

// AppendCompressedWithLength appends the snappy block encoding of src to dst.
// The block format starts with the uncompressed length, so no separate length
// prefix is written.
func (s SnappyCompressor) AppendCompressedWithLength(dst, src []byte) ([]byte, error) {
	maxLen := snappy.MaxEncodedLen(len(src))
	if maxLen < 0 {
		return nil, snappy.ErrTooLarge
	}
	oldLen := len(dst)
	dst = grow(dst, maxLen)
	// snappy.Encode writes from the start of the slice it is given, and reuses
	// it only when its length (not its capacity) fits the worst case.
	encoded := encoders.encode(dst[oldLen:], src)
	return dst[:oldLen+len(encoded)], nil
}

// AppendDecompressedWithLength decodes the snappy block in src, whose
// uncompressed length is its own prefix, and appends the result to dst.
func (s SnappyCompressor) AppendDecompressedWithLength(dst, src []byte) ([]byte, error) {
	n, err := snappy.DecodedLen(src)
	if err != nil {
		return nil, err
	}
	oldLen := len(dst)
	dst = grow(dst, n)
	if _, err := snappy.Decode(dst[oldLen:], src); err != nil {
		return nil, err
	}
	return dst, nil
}

func (s SnappyCompressor) AppendCompressed(dst, src []byte) ([]byte, error) {
	panic("SnappyCompressor.AppendCompressed is not supported")
}

func (s SnappyCompressor) AppendDecompressed(dst, src []byte, decompressedLength uint32) ([]byte, error) {
	panic("SnappyCompressor.AppendDecompressed is not supported")
}

// grow extends b by n bytes, reusing spare capacity when there is enough.
func grow(b []byte, n int) []byte {
	oldLen := len(b)
	if cap(b)-oldLen < n {
		newBuf := make([]byte, oldLen+n)
		copy(newBuf, b)
		b = newBuf
	}
	return b[:oldLen+n]
}
