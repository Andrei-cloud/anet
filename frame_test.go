package anet_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/andrei-cloud/anet"
	"github.com/andrei-cloud/anet/server"
	"github.com/stretchr/testify/require"
)

func TestFrameConfigValidate(t *testing.T) {
	t.Parallel()

	valid := []struct {
		name           string
		cfg            anet.FrameConfig
		wantHeaderSize int
		wantLenSize    int
		wantMaxMsg     int
	}{
		{
			name:           "zero value defaults to v1.0.0",
			cfg:            anet.FrameConfig{},
			wantHeaderSize: 4,
			wantLenSize:    2,
			wantMaxMsg:     65535,
		},
		{
			name:           "no header",
			cfg:            anet.FrameConfig{HeaderSize: anet.NoHeader},
			wantHeaderSize: 0,
			wantLenSize:    2,
			wantMaxMsg:     65535,
		},
		{
			name:           "payShield min 1 byte",
			cfg:            anet.FrameConfig{HeaderSize: 1, HeaderEncoding: anet.HeaderASCIIDecimal},
			wantHeaderSize: 1,
			wantLenSize:    2,
			wantMaxMsg:     65535,
		},
		{
			name:           "payShield max 255 bytes with 32KB cap",
			cfg:            anet.FrameConfig{HeaderSize: 255, HeaderEncoding: anet.HeaderASCIIHex, MaxMessageSize: 32768},
			wantHeaderSize: 255,
			wantLenSize:    2,
			wantMaxMsg:     32768,
		},
		{
			name:           "binary4 default 16MiB cap",
			cfg:            anet.FrameConfig{HeaderSize: 8, LengthEncoding: anet.LengthBinary4},
			wantHeaderSize: 8,
			wantLenSize:    4,
			wantMaxMsg:     16 * 1024 * 1024,
		},
		{
			name:           "ascii4 default 9999 cap",
			cfg:            anet.FrameConfig{HeaderSize: 12, LengthEncoding: anet.LengthASCII4, HeaderPrefix: []byte("SW01")},
			wantHeaderSize: 12,
			wantLenSize:    4,
			wantMaxMsg:     9999,
		},
		{
			name:           "static prefix filling header",
			cfg:            anet.FrameConfig{HeaderSize: 4, HeaderPrefix: []byte("0000")},
			wantHeaderSize: 4,
			wantLenSize:    2,
			wantMaxMsg:     65535,
		},
	}

	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, tc.cfg.Validate())
			require.Equal(t, tc.wantHeaderSize, tc.cfg.EffectiveHeaderSize())
			require.Equal(t, tc.wantLenSize, tc.cfg.LengthPrefixSize())
			require.Equal(t, tc.wantMaxMsg, tc.cfg.EffectiveMaxMessageSize())
		})
	}

	invalid := []struct {
		name string
		cfg  anet.FrameConfig
	}{
		{"negative header size below NoHeader", anet.FrameConfig{HeaderSize: -2}},
		{"header size above 255", anet.FrameConfig{HeaderSize: 256}},
		{"invalid length encoding", anet.FrameConfig{LengthEncoding: anet.LengthEncoding(99)}},
		{"invalid header encoding", anet.FrameConfig{HeaderEncoding: anet.HeaderEncoding(99)}},
		{"prefix longer than header", anet.FrameConfig{HeaderSize: 4, HeaderPrefix: []byte("12345")}},
		{"prefix with NoHeader", anet.FrameConfig{HeaderSize: anet.NoHeader, HeaderPrefix: []byte("A")}},
		{"negative max message size", anet.FrameConfig{MaxMessageSize: -1}},
		{"max message size exceeds binary2 limit", anet.FrameConfig{LengthEncoding: anet.LengthBinary2, MaxMessageSize: 65536}},
		{"max message size exceeds ascii4 limit", anet.FrameConfig{LengthEncoding: anet.LengthASCII4, MaxMessageSize: 10000}},
		{"max message size smaller than header", anet.FrameConfig{HeaderSize: 16, MaxMessageSize: 12}},
	}

	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			t.Parallel()
			err := tc.cfg.Validate()
			require.ErrorIs(t, err, anet.ErrInvalidFrameConfig)
		})
	}
}

func TestLengthEncodingRoundTrip(t *testing.T) {
	t.Parallel()

	t.Run("LengthBinary2", func(t *testing.T) {
		t.Parallel()
		for _, n := range []int{0, 1, 6, 255, 32768, 65535} {
			b, err := anet.LengthBinary2.AppendLength(nil, n)
			require.NoError(t, err)
			require.Len(t, b, 2)
			got, err := anet.LengthBinary2.DecodeLength(b)
			require.NoError(t, err)
			require.Equal(t, n, got)
		}
		_, err := anet.LengthBinary2.AppendLength(nil, 65536)
		require.ErrorIs(t, err, anet.ErrMaxLenExceeded)
		_, err = anet.LengthBinary2.AppendLength(nil, -1)
		require.ErrorIs(t, err, anet.ErrInvalidMsgLength)
	})

	t.Run("LengthBinary4", func(t *testing.T) {
		t.Parallel()
		for _, n := range []int{0, 1, 65535, 100000, 16 * 1024 * 1024} {
			b, err := anet.LengthBinary4.AppendLength(nil, n)
			require.NoError(t, err)
			require.Len(t, b, 4)
			got, err := anet.LengthBinary4.DecodeLength(b)
			require.NoError(t, err)
			require.Equal(t, n, got)
		}
		// High bit set (> math.MaxInt32) must fail with ErrMaxLenExceeded.
		_, err := anet.LengthBinary4.DecodeLength([]byte{0xFF, 0xFF, 0xFF, 0xFF})
		require.ErrorIs(t, err, anet.ErrMaxLenExceeded)
	})

	t.Run("LengthASCII4", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			n    int
			wire string
		}{
			{0, "0000"},
			{6, "0006"},
			{42, "0042"},
			{1234, "1234"},
			{9999, "9999"},
		}
		for _, tc := range cases {
			b, err := anet.LengthASCII4.AppendLength(nil, tc.n)
			require.NoError(t, err)
			require.Equal(t, tc.wire, string(b))
			got, err := anet.LengthASCII4.DecodeLength(b)
			require.NoError(t, err)
			require.Equal(t, tc.n, got)
		}
		_, err := anet.LengthASCII4.AppendLength(nil, 10000)
		require.ErrorIs(t, err, anet.ErrMaxLenExceeded)
		_, err = anet.LengthASCII4.DecodeLength([]byte("00A4"))
		require.ErrorIs(t, err, anet.ErrInvalidMsgLength)
	})
}

func TestFrameConfigReadWriteHelpers(t *testing.T) {
	t.Parallel()

	for _, enc := range []anet.LengthEncoding{anet.LengthBinary2, anet.LengthBinary4, anet.LengthASCII4} {
		t.Run(enc.String(), func(t *testing.T) {
			t.Parallel()
			fc := anet.FrameConfig{LengthEncoding: enc, MaxMessageSize: 1024}
			var buf bytes.Buffer

			payload := []byte("0000NC")
			require.NoError(t, fc.Write(&buf, payload))

			got, err := fc.Read(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			require.Equal(t, payload, got)

			pooled, err := fc.ReadPooled(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			require.Equal(t, payload, pooled)
			anet.PutBuffer(pooled)

			// Oversized write rejected.
			require.ErrorIs(t, fc.Write(&buf, make([]byte, 1025)), anet.ErrMaxLenExceeded)

			// Oversized read rejected before allocation.
			over, err := enc.AppendLength(nil, 2000)
			require.NoError(t, err)
			_, err = fc.Read(bytes.NewReader(over))
			require.ErrorIs(t, err, anet.ErrMaxLenExceeded)
			_, err = fc.ReadPooled(bytes.NewReader(over))
			require.ErrorIs(t, err, anet.ErrMaxLenExceeded)
		})
	}
}

func startFramedEchoServerOnFreePort(t *testing.T, fc anet.FrameConfig, onHdr func(hdr, req []byte)) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	h := server.HeaderHandlerFunc(func(_ *server.ServerConn, hdr, req []byte) ([]byte, error) {
		if onHdr != nil {
			onHdr(hdr, req)
		}
		out := make([]byte, len(req))
		copy(out, req)
		return out, nil
	})
	srv, err := server.NewServer(addr, h, &server.ServerConfig{
		Frame:           fc,
		ShutdownTimeout: time.Second,
	})
	require.NoError(t, err)
	require.NoError(t, srv.Start())

	return addr, func() { _ = srv.Stop() }
}

func TestBrokerAndServerConfigurableHeaders(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		frame     anet.FrameConfig
		multiplex bool
		numReqs   int
		verifyHdr func(t *testing.T, hdr []byte)
	}{
		{
			name:      "no header queue mode",
			frame:     anet.FrameConfig{HeaderSize: anet.NoHeader},
			multiplex: false,
			numReqs:   20,
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Empty(t, hdr)
			},
		},
		{
			name:      "1-byte binary wrap-around queue mode",
			frame:     anet.FrameConfig{HeaderSize: 1, HeaderEncoding: anet.HeaderBinary},
			multiplex: false,
			numReqs:   270, // wraps 256-value uint8 space
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Len(t, hdr, 1)
			},
		},
		{
			name:      "2-byte ASCII decimal wrap-around multiplex",
			frame:     anet.FrameConfig{HeaderSize: 2, HeaderEncoding: anet.HeaderASCIIDecimal},
			multiplex: true,
			numReqs:   120, // wraps 00..99
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Len(t, hdr, 2)
				for _, b := range hdr {
					require.True(t, b >= '0' && b <= '9', "non-digit byte %q", b)
				}
			},
		},
		{
			name:      "4-byte ASCII decimal payShield default multiplex",
			frame:     anet.FrameConfig{HeaderSize: 4, HeaderEncoding: anet.HeaderASCIIDecimal},
			multiplex: true,
			numReqs:   100,
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Len(t, hdr, 4)
				for _, b := range hdr {
					require.True(t, b >= '0' && b <= '9', "non-digit byte %q", b)
				}
			},
		},
		{
			name:      "8-byte ASCII hex with prefix multiplex",
			frame:     anet.FrameConfig{HeaderSize: 8, HeaderEncoding: anet.HeaderASCIIHex, HeaderPrefix: []byte("SW01")},
			multiplex: true,
			numReqs:   80,
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Len(t, hdr, 8)
				require.Equal(t, "SW01", string(hdr[:4]))
				for _, b := range hdr[4:] {
					isHex := (b >= '0' && b <= '9') || (b >= 'A' && b <= 'F')
					require.True(t, isHex, "non-hex byte %q", b)
				}
			},
		},
		{
			name:      "12-byte binary with prefix queue mode",
			frame:     anet.FrameConfig{HeaderSize: 12, HeaderEncoding: anet.HeaderBinary, HeaderPrefix: []byte("HSM:")},
			multiplex: false,
			numReqs:   40,
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Len(t, hdr, 12)
				require.Equal(t, "HSM:", string(hdr[:4]))
			},
		},
		{
			name:      "16-byte ASCII decimal multiplex",
			frame:     anet.FrameConfig{HeaderSize: 16, HeaderEncoding: anet.HeaderASCIIDecimal},
			multiplex: true,
			numReqs:   50,
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Len(t, hdr, 16)
			},
		},
		{
			name:      "255-byte payShield max header ASCII hex multiplex",
			frame:     anet.FrameConfig{HeaderSize: 255, HeaderEncoding: anet.HeaderASCIIHex, HeaderPrefix: []byte("PAYSHIELD-")},
			multiplex: true,
			numReqs:   30,
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Len(t, hdr, 255)
				require.Equal(t, "PAYSHIELD-", string(hdr[:10]))
				// Padding region between prefix (10) and last 16 hex digits is '0'.
				for _, b := range hdr[10 : 255-16] {
					require.Equal(t, byte('0'), b)
				}
			},
		},
		{
			name:      "255-byte payShield max header binary queue",
			frame:     anet.FrameConfig{HeaderSize: 255, HeaderEncoding: anet.HeaderBinary},
			multiplex: false,
			numReqs:   10,
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Len(t, hdr, 255)
				for _, b := range hdr[:255-8] {
					require.Equal(t, byte(0), b)
				}
			},
		},
		{
			name:      "static prefix-only 4-byte header queue mode",
			frame:     anet.FrameConfig{HeaderSize: 4, HeaderPrefix: []byte("0000")},
			multiplex: false,
			numReqs:   15,
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Equal(t, "0000", string(hdr))
			},
		},
		{
			name:      "4-byte binary length prefix with 8-byte ASCII decimal header",
			frame:     anet.FrameConfig{HeaderSize: 8, LengthEncoding: anet.LengthBinary4, HeaderEncoding: anet.HeaderASCIIDecimal},
			multiplex: true,
			numReqs:   40,
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Len(t, hdr, 8)
			},
		},
		{
			name:      "4-byte ASCII decimal length prefix with 6-byte ASCII hex header",
			frame:     anet.FrameConfig{HeaderSize: 6, LengthEncoding: anet.LengthASCII4, HeaderEncoding: anet.HeaderASCIIHex},
			multiplex: true,
			numReqs:   40,
			verifyHdr: func(t *testing.T, hdr []byte) {
				require.Len(t, hdr, 6)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var (
				hdrMu   sync.Mutex
				seenHdr [][]byte
			)
			addr, stop := startFramedEchoServerOnFreePort(t, tc.frame, func(hdr, _ []byte) {
				hdrMu.Lock()
				seenHdr = append(seenHdr, bytes.Clone(hdr))
				hdrMu.Unlock()
			})
			defer stop()

			poolCfg := anet.DefaultPoolConfig()
			poolCfg.ValidationStrategy = anet.ValidationNone
			pool := anet.NewPool(4, anet.NewTCPFactory(poolCfg), addr, poolCfg)
			defer pool.Close()

			bcfg := anet.DefaultBrokerConfig()
			bcfg.Multiplex = tc.multiplex
			bcfg.Frame = tc.frame
			workers := 4
			if tc.multiplex {
				workers = 0
			}
			broker := anet.NewBroker([]anet.Pool{pool}, workers, nil, bcfg)
			if !tc.multiplex {
				go func() { _ = broker.Start() }()
			}
			defer broker.Close()

			// Run concurrently for multiplex, sequentially for wrap-around determinism when <=2 byte IDs.
			if tc.multiplex && tc.frame.EffectiveHeaderSize() >= 4 {
				var wg sync.WaitGroup
				errCh := make(chan error, tc.numReqs)
				for i := 0; i < tc.numReqs; i++ {
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						req := []byte(fmt.Sprintf("NC-%04d", i))
						resp, err := broker.Send(&req)
						if err != nil {
							errCh <- err
							return
						}
						if !bytes.Equal(resp, req) {
							errCh <- fmt.Errorf("got %q want %q", resp, req)
						}
					}(i)
				}
				wg.Wait()
				close(errCh)
				for err := range errCh {
					require.NoError(t, err)
				}
			} else {
				for i := 0; i < tc.numReqs; i++ {
					req := []byte(fmt.Sprintf("NC-%04d", i))
					resp, err := broker.Send(&req)
					require.NoError(t, err)
					require.Equal(t, req, resp)
				}
			}

			hdrMu.Lock()
			require.Len(t, seenHdr, tc.numReqs)
			if tc.verifyHdr != nil {
				for _, h := range seenHdr {
					tc.verifyHdr(t, h)
				}
			}
			hdrMu.Unlock()
		})
	}
}

func TestBrokerInvalidFrameConfigSurfacesError(t *testing.T) {
	t.Parallel()

	invalidConfigs := []struct {
		name string
		cfg  *anet.BrokerConfig
	}{
		{
			name: "header size > 255",
			cfg:  &anet.BrokerConfig{Frame: anet.FrameConfig{HeaderSize: 256}},
		},
		{
			name: "multiplex with NoHeader",
			cfg:  &anet.BrokerConfig{Multiplex: true, Frame: anet.FrameConfig{HeaderSize: anet.NoHeader}},
		},
		{
			name: "multiplex with static prefix-only header",
			cfg:  &anet.BrokerConfig{Multiplex: true, Frame: anet.FrameConfig{HeaderSize: 4, HeaderPrefix: []byte("0000")}},
		},
		{
			name: "max message size smaller than header",
			cfg:  &anet.BrokerConfig{Frame: anet.FrameConfig{HeaderSize: 16, MaxMessageSize: 8}},
		},
	}

	for _, tc := range invalidConfigs {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, tc.cfg.Validate(), anet.ErrInvalidFrameConfig)

			broker := anet.NewBroker(nil, 1, nil, tc.cfg)
			defer broker.Close()

			require.ErrorIs(t, broker.Start(), anet.ErrInvalidFrameConfig)
			req := []byte("NC")
			_, err := broker.Send(&req)
			require.ErrorIs(t, err, anet.ErrInvalidFrameConfig)
			_, err = broker.SendContext(context.Background(), &req)
			require.ErrorIs(t, err, anet.ErrInvalidFrameConfig)
			_, err = broker.SendAsync(&req)
			require.ErrorIs(t, err, anet.ErrInvalidFrameConfig)
			_, err = broker.SendAsyncContext(context.Background(), &req)
			require.ErrorIs(t, err, anet.ErrInvalidFrameConfig)
		})
	}
}

func TestBrokerRejectsCorruptedHeaderPrefixAndPadding(t *testing.T) {
	t.Parallel()

	// Custom TCP peer that echoes the payload but corrupts byte 0 of the header.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	go func() {
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				msg, rerr := anet.Read(conn)
				if rerr != nil {
					return
				}
				// Corrupt first byte of the header (prefix mismatch).
				msg[0] ^= 0xFF
				_ = anet.Write(conn, msg)
			}(c)
		}
	}()

	for _, mux := range []bool{false, true} {
		t.Run(fmt.Sprintf("multiplex=%v", mux), func(t *testing.T) {
			poolCfg := anet.DefaultPoolConfig()
			poolCfg.ValidationStrategy = anet.ValidationNone
			pool := anet.NewPool(1, anet.NewTCPFactory(poolCfg), ln.Addr().String(), poolCfg)
			defer pool.Close()

			bcfg := anet.DefaultBrokerConfig()
			bcfg.Multiplex = mux
			bcfg.Frame = anet.FrameConfig{
				HeaderSize:     8,
				HeaderEncoding: anet.HeaderASCIIDecimal,
				HeaderPrefix:   []byte("SW01"),
			}
			workers := 1
			if mux {
				workers = 0
			}
			broker := anet.NewBroker([]anet.Pool{pool}, workers, nil, bcfg)
			if !mux {
				go func() { _ = broker.Start() }()
			}
			defer broker.Close()

			req := []byte("NC")
			_, err := broker.Send(&req)
			require.Error(t, err)
		})
	}
}

func TestBrokerDynamicMaxPayloadLen(t *testing.T) {
	t.Parallel()

	// HeaderSize 12 + MaxMessageSize 32 => max payload = 20 bytes.
	bcfg := anet.DefaultBrokerConfig()
	bcfg.Frame = anet.FrameConfig{
		HeaderSize:     12,
		MaxMessageSize: 32,
	}
	broker := anet.NewBroker(nil, 1, nil, bcfg)
	defer broker.Close()

	tooBig := make([]byte, 21)
	_, err := broker.Send(&tooBig)
	require.ErrorIs(t, err, anet.ErrMaxLenExceeded)
}

func TestBrokerDefaultWireBytesMatchV100(t *testing.T) {
	t.Parallel()

	// Verify that zero-value FrameConfig produces exact v1.0.0 wire bytes:
	// [2B BE length = 4+len(payload)][4B BE uint32(1)][payload].
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	wireCh := make(chan []byte, 1)
	go func() {
		c, aerr := ln.Accept()
		if aerr != nil {
			return
		}
		defer func() { _ = c.Close() }()
		raw := make([]byte, 2+4+2)
		if _, rerr := c.Read(raw); rerr == nil {
			wireCh <- raw
			_, _ = c.Write(raw)
		}
	}()

	poolCfg := anet.DefaultPoolConfig()
	poolCfg.ValidationStrategy = anet.ValidationNone
	pool := anet.NewPool(1, anet.NewTCPFactory(poolCfg), ln.Addr().String(), poolCfg)
	defer pool.Close()

	broker := anet.NewBroker([]anet.Pool{pool}, 1, nil, nil)
	go func() { _ = broker.Start() }()
	defer broker.Close()

	req := []byte("NC")
	resp, err := broker.Send(&req)
	require.NoError(t, err)
	require.Equal(t, req, resp)

	wire := <-wireCh
	require.Equal(t, uint16(6), binary.BigEndian.Uint16(wire[0:2]))
	require.Equal(t, uint32(1), binary.BigEndian.Uint32(wire[2:6]))
	require.Equal(t, "NC", string(wire[6:8]))
}

func BenchmarkFrameConfig_Write_Small(b *testing.B) {
	fc := anet.FrameConfig{LengthEncoding: anet.LengthBinary2}
	msg := []byte("1234NC")
	var sink discardWriter
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := fc.Write(sink, msg); err != nil {
			b.Fatal(err)
		}
	}
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }
