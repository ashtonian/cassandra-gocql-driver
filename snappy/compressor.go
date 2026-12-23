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
	"errors"
	"slices"

	"github.com/klauspost/compress/s2"
)

// SnappyCompressor implements the Compressor interface and can be used to
// compress incoming and outgoing frames. The snappy compression algorithm
// aims for very high speeds and reasonable compression.
//
// It writes the standard snappy block format. On amd64 and arm64 with the gc
// toolchain it encodes with the assembly encoders of
// github.com/klauspost/compress/s2, which leave the stack of the goroutine
// sending the request as it was; other builds encode with
// github.com/golang/snappy. It decodes with s2, whose decoder also accepts the
// S2 extensions of the snappy format, in blocks that expand by no more than a
// snappy block can.
type SnappyCompressor struct{}

var errSourceTooLarge = errors.New("snappy: source is too large to encode")

// The element of a snappy block that expands the most is a copy of
// densestCopyLength bytes, which takes densestCopySize bytes.
const (
	densestCopyLength = 64
	densestCopySize   = 3
)

func (s SnappyCompressor) Name() string {
	return "snappy"
}

// AppendCompressedWithLength appends the snappy block encoding of src to dst.
// The block format starts with the uncompressed length, so no separate length
// prefix is written.
func (s SnappyCompressor) AppendCompressedWithLength(dst, src []byte) ([]byte, error) {
	maxLen := maxEncodedLen(len(src))
	if maxLen < 0 {
		return nil, errSourceTooLarge
	}
	dst = slices.Grow(dst, maxLen)
	encoded := encode(dst[len(dst):len(dst)+maxLen], src)
	return dst[:len(dst)+len(encoded)], nil
}

// AppendDecompressedWithLength decodes the snappy block in src, whose
// uncompressed length is its own prefix, and appends the result to dst.
//
// A block that states a length which a snappy block of its size cannot decode
// to is rejected. The length is read from the connection, and is checked
// before it is allocated.
func (s SnappyCompressor) AppendDecompressedWithLength(dst, src []byte) ([]byte, error) {
	n, err := s2.DecodedLen(src)
	if err != nil {
		return nil, err
	}
	if uint64(n)*densestCopySize > uint64(len(src))*densestCopyLength {
		return nil, s2.ErrCorrupt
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
