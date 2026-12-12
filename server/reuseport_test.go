//go:build unix

package server

import (
	"net"
	"testing"
)

func TestServerReusePort(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()

	handler := HandlerFunc(func(_ *ServerConn, req []byte) ([]byte, error) {
		return req, nil
	})

	srv1, err := NewServer(addr, handler, &ServerConfig{ReusePort: true})
	if err != nil {
		t.Fatalf("NewServer(1) failed: %v", err)
	}
	if err := srv1.Start(); err != nil {
		t.Fatalf("srv1.Start() failed: %v", err)
	}
	defer func() { _ = srv1.Stop() }()

	srv2, err := NewServer(addr, handler, &ServerConfig{ReusePort: true})
	if err != nil {
		t.Fatalf("NewServer(2) failed: %v", err)
	}
	if err := srv2.Start(); err != nil {
		t.Fatalf("srv2.Start() failed: %v", err)
	}
	defer func() { _ = srv2.Stop() }()
}
