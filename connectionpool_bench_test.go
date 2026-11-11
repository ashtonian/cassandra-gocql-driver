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
	"fmt"
	"testing"

	"github.com/apache/cassandra-gocql-driver/v2/internal/streams"
)

func newBenchConns(n int) []*Conn {
	conns := make([]*Conn, n)
	for i := range conns {
		conns[i] = &Conn{streams: streams.New(protoVersion4)}
	}
	return conns
}

func newBenchHostConnPool(conns []*Conn) *hostConnPool {
	pool := &hostConnPool{
		host:   &HostInfo{},
		size:   len(conns),
		policy: SingleSlotConnPolicy(),
	}
	pool.state.Store(&hostPoolState{
		layout:  singleSlotLayout{},
		perSlot: len(conns),
		want:    len(conns),
		slots:   [][]*Conn{conns},
		all:     conns,
		spares:  make([][]*Conn, 1),
	})
	return pool
}

var benchSelectedHost SelectedHost = &selectedHost{}

func benchPick(pool *hostConnPool) *Conn {
	return pool.Pick(benchSelectedHost, nil)
}

func BenchmarkHostConnPoolPick(b *testing.B) {
	for _, numConns := range []int{1, 2, 8} {
		b.Run(fmt.Sprintf("conns=%d/serial", numConns), func(b *testing.B) {
			pool := newBenchHostConnPool(newBenchConns(numConns))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if benchPick(pool) == nil {
					b.Fatal("no connection picked")
				}
			}
		})

		b.Run(fmt.Sprintf("conns=%d/parallel", numConns), func(b *testing.B) {
			pool := newBenchHostConnPool(newBenchConns(numConns))
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if benchPick(pool) == nil {
						b.Fatal("no connection picked")
					}
				}
			})
		})
	}
}

// BenchmarkHostConnPoolPickPreferredSlot picks for a request routed by token
// from a pool whose layout prefers the token's slot.
func BenchmarkHostConnPoolPickPreferredSlot(b *testing.B) {
	const slots = 8
	pool := &hostConnPool{host: &HostInfo{}, size: 1, policy: testSlotPolicy{}, logger: nopLoggerSingleton}
	pool.state.Store(&hostPoolState{want: 1})
	for slot := 0; slot < slots; slot++ {
		pool.place(newTestSlotConn(slot, slots))
	}
	replica := &tokenSelectedHost{host: pool.host, iter: &tokenAwareHostIter{token: murmur3Token(-4242)}}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if pool.Pick(replica, nil) == nil {
			b.Fatal("no connection picked")
		}
	}
}
