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
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/cassandra-gocql-driver/v2/internal/streams"
	"github.com/apache/cassandra-gocql-driver/v2/lz4"
	"github.com/apache/cassandra-gocql-driver/v2/snappy"
)

// fixedCompressor returns a compressor function for newFramerPool that always
// returns c.
func fixedCompressor(c Compressor) func() Compressor {
	return func() Compressor { return c }
}

func TestFramerPoolReleaseResetsFramer(t *testing.T) {
	p := newFramerPool(requestFramers, fixedCompressor(lz4.LZ4Compressor{}), protoVersion4, GlobalTypes)
	f := p.get()
	f.trace()
	f.payload()
	f.header = &frameHeader{}
	f.traceID = []byte("0123456789abcdef")
	f.customPayload = map[string][]byte{"k": nil}
	require.NoError(t, f.writeQueryFrame(1, "SELECT 1", &queryParams{consistency: One}, nil))
	buf := f.buf

	f.release()

	assert.Nil(t, f.header)
	assert.Nil(t, f.traceID)
	assert.Nil(t, f.customPayload)
	assert.Zero(t, f.uncompressedBodySize)
	assert.Empty(t, f.buf)
	assert.Same(t, &buf[:1][0], &f.buf[:1][0], "a typical buffer is kept for reuse")
}

// TestCompressorNotSupportedByServer checks that the connection stops
// compressing when the server's SUPPORTED options do not offer the configured
// compressor. The test server offers none, and rejects compressed frames and
// segments it cannot read.
func TestCompressorNotSupportedByServer(t *testing.T) {
	tests := []struct {
		name       string
		proto      protoVersion
		compressor Compressor
	}{
		{"v4-lz4", protoVersion4, lz4.LZ4Compressor{}},
		{"v4-snappy", protoVersion4, snappy.SnappyCompressor{}},
		{"v5-lz4", protoVersion5, lz4.LZ4Compressor{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := NewTestServer(t, byte(tt.proto), context.Background())
			defer srv.Stop()

			cluster := testCluster(tt.proto, srv.Address)
			cluster.Compressor = tt.compressor
			db, err := cluster.CreateSession()
			require.NoError(t, err)
			defer db.Close()
			for i := 0; i < 3; i++ {
				require.NoError(t, db.Query("void").Exec())
			}
		})
	}
}

// TestFramerPoolGetUsesCurrentCompressor checks that every framer handed out
// uses the connection's compressor at that time, whether it is new or reused:
// the handshake drops the configured compressor when the server does not
// support it, after the pools are created.
func TestFramerPoolGetUsesCurrentCompressor(t *testing.T) {
	var compressor Compressor = lz4.LZ4Compressor{}
	p := newFramerPool(requestFramers, func() Compressor { return compressor }, protoVersion4, GlobalTypes)
	// Several framers go back to the pool, so that the next gets reuse some of
	// them even though sync.Pool drops items at random under -race.
	const n = 8
	framers := make([]*framer, n)
	for i := range framers {
		framers[i] = p.get()
		assert.NotNil(t, framers[i].compres)
		assert.Equal(t, byte(flagCompress), framers[i].flags)
	}
	for _, f := range framers {
		f.release()
	}

	compressor = nil
	for i := range framers {
		framers[i] = p.get()
		assert.Nil(t, framers[i].compres)
		assert.Zero(t, framers[i].flags)
	}
	for _, f := range framers {
		f.release()
	}
}

func TestFramerPoolShrinksOversizedBuffers(t *testing.T) {
	p := newFramerPool(responseFramers, fixedCompressor(nil), protoVersion4, GlobalTypes)
	for i := 0; i < 8; i++ {
		f := p.get()
		f.uncompressedBodySize = 1 << 10
		f.release()
	}

	f := p.get()
	f.readBuffer = make([]byte, 8<<20)
	f.uncompressedBodySize = 1 << 10
	f.release()

	assert.Less(t, cap(f.readBuffer), 64<<10)
}

func TestFramerReleaseOnce(t *testing.T) {
	p := newFramerPool(responseFramers, fixedCompressor(nil), protoVersion4, GlobalTypes)
	f := p.get()
	f.release()
	f.release()

	assert.NotSame(t, p.get(), p.get(), "a double release must not put the framer in the pool twice")
}

func TestFramerReleaseWithoutPool(t *testing.T) {
	var nilFramer *framer
	assert.NotPanics(t, nilFramer.release)
	assert.NotPanics(t, newFramer(nil, protoVersion4, nil).release)
}

// echoRowsBody returns a ROWS result body with one blob column and a single
// row holding value.
func echoRowsBody(value []byte) []byte {
	f := newFramer(nil, protoVersion4, nil)
	f.writeInt(resultKindRows)
	f.writeInt(int32(flagGlobalTableSpec))
	f.writeInt(1)
	f.writeString("ks")
	f.writeString("tbl")
	f.writeString("value")
	f.writeShort(uint16(TypeBlob))
	f.writeInt(1)
	f.writeBytes(value)
	return f.buf
}

// readEchoRequest reads one request as the server and returns its header and
// uncompressed body. On protocol v5 the request may span several segments.
func readEchoRequest(r io.Reader, proto byte, compressor Compressor, segments *segmentReader) (frameHeader, []byte, error) {
	if proto < protoVersion5 {
		return readByteMetricsRequest(r, proto, compressor)
	}
	var frame []byte
	for {
		payload, selfContained, err := segments.read(r, compressor)
		if err != nil {
			return frameHeader{}, nil, err
		}
		frame = append(frame, payload...)
		if selfContained || len(frame) >= frameHeadSize && len(frame) >= frameHeadSize+int(readInt(frame[5:])) {
			break
		}
	}
	head, err := readHeader(bytes.NewReader(frame), make([]byte, frameHeadSize))
	return head, frame[frameHeadSize:], err
}

// serveEcho answers each QUERY on server with a ROWS result whose only value is
// the query's statement, until the connection closes.
func serveEcho(t *testing.T, server net.Conn, proto byte, compressor Compressor) {
	var segments segmentReader
	for {
		head, body, err := readEchoRequest(server, proto, compressor, &segments)
		if err != nil {
			return
		}
		statement, err := (&framer{buf: body}).readLongString()
		if err != nil {
			t.Error(err)
			return
		}

		f := newFramer(compressor, proto, GlobalTypes)
		f.writeHeader(f.flags, opResult, head.stream)
		f.buf[0] |= protoDirectionMask
		f.buf = append(f.buf, echoRowsBody([]byte(statement))...)
		if err := f.finish(); err != nil {
			t.Error(err)
			return
		}
		if proto > protoVersion4 {
			if err := f.prepareModernLayout(); err != nil {
				t.Error(err)
				return
			}
		}
		if _, err := server.Write(f.buf); err != nil {
			return
		}
	}
}

// newEchoConn returns a Conn whose receive loop is running against serveEcho
// over loopback TCP.
func newEchoConn(t *testing.T, proto byte, compressor Compressor) *Conn {
	server, client, err := tcpConnPair()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	c := &Conn{
		r: &connReader{conn: client, r: bufio.NewReader(client)},
		w: &deadlineContextWriter{
			w: client, timeout: 10 * time.Second, semaphore: make(chan struct{}, 1), quit: make(chan struct{}),
		},
		version: proto, compressor: compressor, streams: streams.New(int(proto)),
		calls: make(map[int]*callReq), ctx: ctx, cancel: cancel,
		session: &Session{types: GlobalTypes}, requestTimeout: 10 * time.Second, host: &HostInfo{},
		logger: &defaultLogger{}, errorHandler: connErrorHandlerFn(func(*Conn, error, bool) {}),
	}
	c.initFramerPools()

	served := make(chan struct{})
	go func() {
		defer close(served)
		serveEcho(t, server, proto, compressor)
	}()
	received := make(chan struct{})
	go func() {
		defer close(received)
		for c.recv(ctx, true) == nil {
		}
	}()
	t.Cleanup(func() {
		cancel()
		client.Close()
		server.Close()
		<-served
		<-received
	})
	return c
}

// queryEcho runs statement on c and returns the value of the single row.
func queryEcho(c *Conn, statement string) ([]byte, error) {
	framer, err := c.execWithMetrics(c.ctx, &writeQueryFrame{
		statement: statement, params: queryParams{consistency: One},
	}, nil, nil)
	if err != nil {
		return nil, err
	}
	frame, err := framer.parseFrame()
	if err != nil {
		framer.release()
		return nil, err
	}
	rows, ok := frame.(*resultRowsFrame)
	if !ok {
		framer.release()
		return nil, fmt.Errorf("unexpected response %T: %v", frame, frame)
	}
	iter := &Iter{framer: framer, meta: rows.meta, numRows: rows.numRows}
	var value []byte
	iter.Scan(&value)
	// Overwrite the buffers that the next response reuses, so that a value
	// aliasing them shows up whichever framer sync.Pool hands out next.
	overwrite(framer.buf[:cap(framer.buf)])
	overwrite(framer.readBuffer[:cap(framer.readBuffer)])
	return value, iter.Close()
}

func overwrite(b []byte) {
	for i := range b {
		b[i] = 0xff
	}
}

var echoCodecs = []struct {
	name       string
	proto      byte
	compressor Compressor
}{
	{"v4-plain", protoVersion4, nil},
	{"v4-lz4", protoVersion4, lz4.LZ4Compressor{}},
	{"v4-snappy", protoVersion4, snappy.SnappyCompressor{}},
	{"v5-plain", protoVersion5, nil},
	{"v5-lz4", protoVersion5, lz4.LZ4Compressor{}},
}

// TestScannedValuesOutliveRecycledFramers checks that values unmarshalled by
// the driver stay intact after the framer they were read from is recycled
// for later responses. queryEcho overwrites the framer's buffers before
// releasing it, so an aliasing value is caught on every run.
func TestScannedValuesOutliveRecycledFramers(t *testing.T) {
	for _, tc := range echoCodecs {
		t.Run(tc.name, func(t *testing.T) {
			c := newEchoConn(t, tc.proto, tc.compressor)
			first, err := queryEcho(c, "first value")
			require.NoError(t, err)
			for i := 0; i < 10; i++ {
				_, err := queryEcho(c, strings.Repeat("x", 11))
				require.NoError(t, err)
			}
			assert.Equal(t, "first value", string(first))
		})
	}
}

// TestScannerInvalidatesRowOfRecycledFramer checks that a row which was not
// scanned before the scanner moved past its page can no longer be scanned: the
// page's buffer is already reused for other responses.
func TestScannerInvalidatesRowOfRecycledFramer(t *testing.T) {
	p := newFramerPool(responseFramers, fixedCompressor(nil), protoVersion4, GlobalTypes)
	page := p.get()
	page.header = &frameHeader{version: protoVersion4 | protoDirectionMask, op: opResult}
	page.buf = echoRowsBody([]byte("first page"))
	parsed, err := page.parseFrame()
	require.NoError(t, err)
	rows := parsed.(*resultRowsFrame)
	lastPage := &nextIter{next: &Iter{meta: rows.meta}}
	lastPage.once.Do(func() {})
	scanner := (&Iter{framer: page, meta: rows.meta, numRows: rows.numRows, next: lastPage}).Scanner()

	require.True(t, scanner.Next())
	require.False(t, scanner.Next())

	var value []byte
	require.EqualError(t, scanner.Scan(&value), "gocql: Scan called without calling Next")
	require.Empty(t, value)
	require.NoError(t, scanner.Err())
}

// TestPooledFramersConcurrentQueries runs many concurrent queries on one
// connection, with response sizes from a few bytes to several v5 segments,
// and checks that every response carries exactly its own request's data.
// Run it with -race: a framer recycled while still referenced shows up both
// as a data race and as a mismatched value.
func TestPooledFramersConcurrentQueries(t *testing.T) {
	sizes := []int{10, 1 << 10, 40 << 10, 300 << 10}
	const (
		goroutines = 8
		queries    = 30
	)
	for _, tc := range echoCodecs {
		t.Run(tc.name, func(t *testing.T) {
			c := newEchoConn(t, tc.proto, tc.compressor)
			var wg sync.WaitGroup
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					for i := 0; i < queries; i++ {
						token := fmt.Sprintf("goroutine %d query %d;", g, i)
						size := sizes[(g+i)%len(sizes)]
						statement := strings.Repeat(token, size/len(token)+1)
						got, err := queryEcho(c, statement)
						if !assert.NoError(t, err) {
							return
						}
						if !assert.True(t, bytes.Equal([]byte(statement), got),
							"response of %d bytes does not match request %q", len(got), token) {
							return
						}
					}
				}(g)
			}
			wg.Wait()
		})
	}
}
