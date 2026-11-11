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

import (
	"slices"

	"github.com/klauspost/compress/s2"
)

// SnappyCompressor implements the Compressor interface and can be used to
// compress incoming and outgoing frames. The snappy compression algorithm
// aims for very high speeds and reasonable compression.
//
// It writes the standard snappy block format. It uses the snappy-compatible
// codec of github.com/klauspost/compress/s2, whose decoder also accepts the
// S2 extensions of that format.
type SnappyCompressor struct{}

func (s SnappyCompressor) Name() string {
	return "snappy"
}

// AppendCompressedWithLength appends the snappy block encoding of src to dst.
// The block format starts with the uncompressed length, so no separate length
// prefix is written.
func (s SnappyCompressor) AppendCompressedWithLength(dst, src []byte) ([]byte, error) {
	maxLen := s2.MaxEncodedLen(len(src))
	if maxLen < 0 {
		return nil, s2.ErrTooLarge
	}
	dst = slices.Grow(dst, maxLen)
	// On amd64 and arm64 s2 keeps its hash tables in pools. The 32 KiB table
	// github.com/golang/snappy keeps on the stack would leave every goroutine
	// with a request in flight holding a 64 KiB stack. With maxLen bytes of
	// spare capacity EncodeSnappy encodes in place.
	encoded := s2.EncodeSnappy(dst[len(dst):], src)
	return dst[:len(dst)+len(encoded)], nil
}

// AppendDecompressedWithLength decodes the snappy block in src, whose
// uncompressed length is its own prefix, and appends the result to dst.
func (s SnappyCompressor) AppendDecompressedWithLength(dst, src []byte) ([]byte, error) {
	n, err := s2.DecodedLen(src)
	if err != nil {
		return nil, err
	}
	dst = slices.Grow(dst, n)
	decoded, err := s2.Decode(dst[len(dst):], src)
	if err != nil {
		return nil, err
	}
	return dst[:len(dst)+len(decoded)], nil
}

func (s SnappyCompressor) AppendCompressed(dst, src []byte) ([]byte, error) {
	panic("SnappyCompressor.AppendCompressed is not supported")
}

func (s SnappyCompressor) AppendDecompressed(dst, src []byte, decompressedLength uint32) ([]byte, error) {
	panic("SnappyCompressor.AppendDecompressed is not supported")
}
