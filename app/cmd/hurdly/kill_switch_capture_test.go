//go:build linux

package main

import (
	"bytes"
	"encoding/binary"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// TestManagementReloadCapture runs the real authenticated management reload
// regression while inspecting only packets in an isolated loopback namespace.
func TestManagementReloadCapture(t *testing.T) {
	if os.Getenv("HURDLY_CAPTURE_ISOLATED") != "1" {
		t.Skip("isolated capture container only")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatal("container required")
	}
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	if len(interfaces) != 1 || interfaces[0].Name != "lo" {
		t.Fatalf("network not isolated: %+v", interfaces)
	}
	fd, err := syscall.Socket(syscall.AF_PACKET, syscall.SOCK_RAW, 0x0300)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err = syscall.Bind(fd, &syscall.SockaddrLinklayer{Protocol: 0x0300, Ifindex: interfaces[0].Index}); err != nil {
		t.Fatal(err)
	}
	if err = syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &syscall.Timeval{Usec: 100000}); err != nil {
		t.Fatal(err)
	}
	packets := make(chan []byte, 8192)
	done := make(chan struct{})
	var dropped atomic.Uint64
	go func() {
		b := make([]byte, 65536)
		for {
			n, _, e := syscall.Recvfrom(fd, b, 0)
			if e != nil {
				select {
				case <-done:
					return
				default:
					continue
				}
			}
			p := append([]byte(nil), b[:n]...)
			select {
			case packets <- p:
			default:
				dropped.Add(1)
			}
		}
	}()
	defer close(done)
	TestReloadRevokesOnlyEstablishedDirectFallback(t)
	// The fixture uses distinct TCP writes "before", "direct", and "after".
	// A destination reached by both before and direct is the controlled origin;
	// client-to-listener packets have different destination ports.
	before, direct, after := map[uint16]bool{}, map[uint16]bool{}, map[uint16]bool{}
	until := time.After(500 * time.Millisecond)
	for {
		select {
		case p := <-packets:
			port, payload, ok := captureTCPDestination(p)
			if !ok {
				continue
			}
			switch {
			case bytes.Equal(payload, []byte("before")):
				before[port] = true
			case bytes.Equal(payload, []byte("direct")):
				direct[port] = true
			case bytes.Equal(payload, []byte("after")):
				after[port] = true
			}
		case <-until:
			if dropped.Load() != 0 {
				t.Fatal("capture queue overflow")
			}
			common := 0
			for port := range before {
				if direct[port] {
					common++
					if after[port] {
						t.Fatalf("post-enable fallback payload reached origin port %d", port)
					}
				}
			}
			if common != 1 {
				t.Fatalf("expected one controlled origin, before=%v direct=%v", before, direct)
			}
			t.Log("captured fallback before reload and explicit direct after reload; no post-enable fallback at origin")
			return
		}
	}
}

func captureTCPDestination(frame []byte) (uint16, []byte, bool) {
	// AF_PACKET loopback presents an Ethernet header before IPv4.
	if len(frame) < 14+20 || binary.BigEndian.Uint16(frame[12:14]) != 0x0800 {
		return 0, nil, false
	}
	ip := frame[14:]
	if ip[0]>>4 != 4 || ip[9] != 6 {
		return 0, nil, false
	}
	ihl := int(ip[0]&15) * 4
	if ihl < 20 || len(ip) < ihl+20 {
		return 0, nil, false
	}
	tcp := ip[ihl:]
	hlen := int(tcp[12]>>4) * 4
	if hlen < 20 || len(tcp) < hlen {
		return 0, nil, false
	}
	total := int(binary.BigEndian.Uint16(ip[2:4]))
	if total < ihl+hlen || total > len(ip) {
		return 0, nil, false
	}
	return binary.BigEndian.Uint16(tcp[2:4]), tcp[hlen : total-ihl], true
}
