//go:build (amd64 || arm64) && !noasm && gc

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

import "github.com/klauspost/compress/s2"

// This build encodes with the assembly encoders of
// github.com/klauspost/compress/s2. They take their hash tables from pools and
// run with 24-byte stack frames, so compressing a request does not grow the
// stack of the goroutine that sends it and then waits for the response. The
// build constraint is that of s2's encode_asm.go.

func maxEncodedLen(n int) int {
	return s2.MaxEncodedLen(n)
}

// encode writes the snappy block encoding of src from the start of dst, which
// must have room for maxEncodedLen(len(src)) bytes, and returns it.
func encode(dst, src []byte) []byte {
	return s2.EncodeSnappy(dst, src)
}
