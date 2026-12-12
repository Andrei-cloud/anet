package server

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/andrei-cloud/anet"
	"github.com/stretchr/testify/require"
)

func TestServerConfigurableHeaderLengths(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		headerSize int
		header     []byte
		payload    []byte
	}{
		{
			name:       "NoHeader (0 bytes)",
			headerSize: anet.NoHeader,
			header:     nil,
			payload:    []byte("NC"),
		},
		{
			name:       "1-byte ASCII header",
			headerSize: 1,
			header:     []byte("A"),
			payload:    []byte("NC"),
		},
		{
			name:       "2-byte ASCII header",
			headerSize: 2,
			header:     []byte("01"),
			payload:    []byte("NC"),
		},
		{
			name:       "default 4-byte ASCII header",
			headerSize: 0, // defaults to 4
			header:     []byte("1234"),
			payload:    []byte("NC"),
		},
		{
			name:       "4-byte EBCDIC header echoed verbatim",
			headerSize: 4,
			header:     []byte{0xF1, 0xF2, 0xF3, 0xF4},
			payload:    []byte("NC"),
		},
		{
			name:       "4-byte binary header with control chars echoed verbatim",
			headerSize: 4,
			header:     []byte{0x00, 0x02, 0x19, 0x03},
			payload:    []byte("NC"),
		},
		{
			name:       "8-byte ASCII header",
			headerSize: 8,
			header:     []byte("00000001"),
			payload:    []byte("NO00"),
		},
		{
			name:       "12-byte switch header",
			headerSize: 12,
			header:     []byte("POS000000042"),
			payload:    []byte("A00001U"),
		},
		{
			name:       "16-byte header",
			headerSize: 16,
			header:     []byte("SWITCH-NODE-0001"),
			payload:    []byte("B20004TEST"),
		},
		{
			name:       "255-byte max payShield header",
			headerSize: 255,
			header:     bytes.Repeat([]byte("H"), 255),
			payload:    []byte("NC"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var (
				mu         sync.Mutex
				seenHeader []byte
				seenReq    []byte
			)
			handler := HeaderHandlerFunc(func(_ *ServerConn, hdr, req []byte) ([]byte, error) {
				mu.Lock()
				seenHeader = append([]byte(nil), hdr...)
				seenReq = append([]byte(nil), req...)
				mu.Unlock()

				// Verify 3-index slice cap prevents header append from bleeding into req.
				if len(hdr) > 0 && cap(hdr) != len(hdr) {
					return nil, fmt.Errorf("header cap %d != len %d", cap(hdr), len(hdr))
				}

				resp := append([]byte("RESP:"), req...)
				return resp, nil
			})

			srv, err := NewServer("127.0.0.1:0", handler, &ServerConfig{
				Frame: anet.FrameConfig{HeaderSize: tc.headerSize},
			})
			require.NoError(t, err)
			require.NoError(t, srv.Start())
			defer func() { _ = srv.Stop() }()

			conn, err := net.Dial("tcp", srv.listener.Addr().String())
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()

			wireReq := append(append([]byte(nil), tc.header...), tc.payload...)
			require.NoError(t, anet.Write(conn, wireReq))
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))

			wireResp, err := anet.Read(conn)
			require.NoError(t, err)

			wantResp := append(append([]byte(nil), tc.header...), append([]byte("RESP:"), tc.payload...)...)
			require.Equal(t, wantResp, wireResp)

			mu.Lock()
			if len(tc.header) == 0 {
				require.Empty(t, seenHeader)
			} else {
				require.Equal(t, tc.header, seenHeader)
			}
			require.Equal(t, tc.payload, seenReq)
			mu.Unlock()
		})
	}
}

func TestServerLengthEncodings(t *testing.T) {
	t.Parallel()

	for _, enc := range []anet.LengthEncoding{anet.LengthBinary2, anet.LengthBinary4, anet.LengthASCII4} {
		t.Run(enc.String(), func(t *testing.T) {
			t.Parallel()

			fc := anet.FrameConfig{
				HeaderSize:     8,
				LengthEncoding: enc,
			}
			srv, err := NewServer("127.0.0.1:0", HandlerFunc(func(_ *ServerConn, req []byte) ([]byte, error) {
				return req, nil
			}), &ServerConfig{Frame: fc})
			require.NoError(t, err)
			require.NoError(t, srv.Start())
			defer func() { _ = srv.Stop() }()

			conn, err := net.Dial("tcp", srv.listener.Addr().String())
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()

			frame := []byte("HDR00001NC")
			require.NoError(t, fc.Write(conn, frame))
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))

			resp, err := fc.Read(conn)
			require.NoError(t, err)
			require.Equal(t, frame, resp)
		})
	}
}

func TestServerRejectsInvalidFrameConfig(t *testing.T) {
	t.Parallel()

	echo := HandlerFunc(func(_ *ServerConn, req []byte) ([]byte, error) { return req, nil })

	for _, cfg := range []*ServerConfig{
		{Frame: anet.FrameConfig{HeaderSize: -2}},
		{Frame: anet.FrameConfig{HeaderSize: 256}},
		{Frame: anet.FrameConfig{LengthEncoding: anet.LengthEncoding(9)}},
		{Frame: anet.FrameConfig{HeaderSize: 16, MaxMessageSize: 8}},
		{Frame: anet.FrameConfig{LengthEncoding: anet.LengthBinary2, MaxMessageSize: 70000}},
	} {
		_, err := NewServer("127.0.0.1:0", echo, cfg)
		require.ErrorIs(t, err, anet.ErrInvalidFrameConfig)
	}
}

func TestServerRejectsShortAndOversizedInboundFrames(t *testing.T) {
	t.Parallel()

	fc := anet.FrameConfig{
		HeaderSize:     8,
		MaxMessageSize: 32,
	}
	srv, err := NewServer("127.0.0.1:0", HandlerFunc(func(_ *ServerConn, req []byte) ([]byte, error) {
		return req, nil
	}), &ServerConfig{Frame: fc})
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	t.Cleanup(func() { _ = srv.Stop() })

	t.Run("shorter than headerSize closes connection", func(t *testing.T) {
		t.Parallel()
		conn, err := net.Dial("tcp", srv.listener.Addr().String())
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()

		// 4 bytes < 8-byte configured header size.
		require.NoError(t, anet.Write(conn, []byte("1234")))
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
		_, err = anet.Read(conn)
		require.Error(t, err)
	})

	t.Run("larger than MaxMessageSize closes connection", func(t *testing.T) {
		t.Parallel()
		conn, err := net.Dial("tcp", srv.listener.Addr().String())
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()

		// Send only the 2-byte length prefix advertising 64 bytes (> 32 max)
		// to verify rejection happens before allocating/reading the body.
		_, err = conn.Write([]byte{0x00, 0x40})
		require.NoError(t, err)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
		buf := make([]byte, 1)
		_, err = conn.Read(buf)
		require.ErrorIs(t, err, io.EOF)
	})
}

// TestServerRejectsOversizedOutboundResponse is the regression test for the
// v1.0.0 writer truncation bug where headerSize+len(resp) > maxMessageSize
// silently wrapped uint16 and desynchronized the TCP stream.
func TestServerRejectsOversizedOutboundResponse(t *testing.T) {
	t.Parallel()

	fc := anet.FrameConfig{
		HeaderSize:     8,
		MaxMessageSize: 32,
	}
	srv, err := NewServer("127.0.0.1:0", HandlerFunc(func(_ *ServerConn, _ []byte) ([]byte, error) {
		// 8 (header) + 30 (resp) = 38 > 32 maxMessageSize.
		return make([]byte, 30), nil
	}), &ServerConfig{Frame: fc})
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	t.Cleanup(func() { _ = srv.Stop() })

	conn, err := net.Dial("tcp", srv.listener.Addr().String())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	require.NoError(t, anet.Write(conn, []byte("12345678NC")))
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	_, err = anet.Read(conn)
	require.Error(t, err)
}

func TestServerWriterBurstBatchingCustomHeader(t *testing.T) {
	t.Parallel()

	fc := anet.FrameConfig{HeaderSize: 12}
	srv, err := NewServer("127.0.0.1:0", HandlerFunc(
		func(_ *ServerConn, req []byte) ([]byte, error) { return req, nil }),
		&ServerConfig{Frame: fc},
	)
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	t.Cleanup(func() { _ = srv.Stop() })

	conn, err := net.Dial("tcp", srv.listener.Addr().String())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	const n = 200
	for i := 0; i < n; i++ {
		frame := []byte(fmt.Sprintf("SW01%08dNC", i))
		require.NoError(t, fc.Write(conn, frame))
	}

	got := make(map[string]bool, n)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	for i := 0; i < n; i++ {
		resp, err := fc.Read(conn)
		require.NoError(t, err)
		require.Len(t, resp, 14)
		require.Equal(t, "NC", string(resp[12:]))
		got[string(resp[:12])] = true
	}
	require.Len(t, got, n, "every 12-byte-header burst response must arrive intact")
}

func TestServerNoHeaderEmptyFrame(t *testing.T) {
	t.Parallel()

	fc := anet.FrameConfig{HeaderSize: anet.NoHeader}
	srv, err := NewServer("127.0.0.1:0", HandlerFunc(func(_ *ServerConn, req []byte) ([]byte, error) {
		if len(req) == 0 {
			return []byte{}, nil
		}
		return req, nil
	}), &ServerConfig{Frame: fc})
	require.NoError(t, err)
	require.NoError(t, srv.Start())
	t.Cleanup(func() { _ = srv.Stop() })

	conn, err := net.Dial("tcp", srv.listener.Addr().String())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	require.NoError(t, fc.Write(conn, []byte{}))
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	resp, err := fc.Read(conn)
	require.NoError(t, err)
	require.Empty(t, resp)
}
