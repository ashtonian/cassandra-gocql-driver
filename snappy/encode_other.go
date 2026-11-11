//go:build !((amd64 || arm64) && !noasm && gc)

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

import "github.com/golang/snappy"

// Builds without the assembly encoders of github.com/klauspost/compress/s2
// encode with github.com/golang/snappy. s2's pure Go encoders recurse once per
// 64 bytes of a long match, so a large, repetitive request could exhaust the
// stack. golang/snappy's encoders keep a 32 KiB hash table on the stack instead: each
// goroutine that compresses grows its stack to 64 KiB, until a garbage
// collection shrinks it.

func maxEncodedLen(n int) int {
	return snappy.MaxEncodedLen(n)
}

// encode writes the snappy block encoding of src from the start of dst, which
// must have room for maxEncodedLen(len(src)) bytes, and returns it.
func encode(dst, src []byte) []byte {
	return snappy.Encode(dst, src)
}
