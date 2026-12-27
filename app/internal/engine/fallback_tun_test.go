//go:build linux

package engine_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
)

func TestFallbackTUNCapture(t *testing.T) {
	peer := os.Getenv("HURDLY_TUN_CAPTURE_TARGET")
	if peer == "" {
		t.Skip("isolated TUN gateway only")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatal("container required")
	}
	ip := net.ParseIP(peer)
	if ip == nil || ip.To4() == nil || !ip.IsPrivate() {
		t.Fatal("private IPv4 peer required")
	}
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	var eth net.Interface
	for _, i := range interfaces {
		if i.Name == "eth0" {
			eth = i
		} else if i.Name != "lo" {
			t.Fatalf("unexpected interface %s", i.Name)
		}
	}
	if eth.Index == 0 {
		t.Fatal("isolated bridge interface missing")
	}
	fd, err := syscall.Socket(syscall.AF_PACKET, syscall.SOCK_RAW, 0x0300)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err = syscall.Bind(fd, &syscall.SockaddrLinklayer{Protocol: 0x0300, Ifindex: eth.Index}); err != nil {
		t.Fatal(err)
	}
	_ = syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &syscall.Timeval{Usec: 100000})
	packets := make(chan []byte, 4096)
	var dropped atomic.Int64
	done := make(chan struct{})
	defer close(done)
	go func() {
		buf := make([]byte, 65536)
		for {
			n, _, e := syscall.Recvfrom(fd, buf, 0)
			if e != nil {
				select {
				case <-done:
					return
				default:
					continue
				}
			}
			p := append([]byte(nil), buf[:n]...)
			select {
			case packets <- p:
			default:
				dropped.Add(1)
			}
		}
	}()
	for _, action := range []string{"proxy", "block", "direct", "fallback"} {
		t.Run(action, func(t *testing.T) {
			policy := config.Policy{Name: "p", DefaultAction: action}
			if action == "fallback" {
				policy.DefaultAction, policy.Fallback = "proxy", "direct"
			}
			cfg := &config.Config{Policies: []config.Policy{policy}, Listeners: []config.Listener{{Name: "tun", Type: "tun", Pool: "missing", Policy: "p", UDP: true, TUNAddress: []string{"172.30.0.1/30"}, TUNRoutes: []string{peer + "/32"}}}}
			instance, e := engine.StartPortable(context.Background(), cfg, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer instance.Close()
			marker := []byte(fmt.Sprintf("hurdly-tun-capture-%s", action))
			c, e := net.DialTimeout("udp4", net.JoinHostPort(peer, "8091"), time.Second)
			if e != nil {
				t.Fatal(e)
			}
			if _, e = c.Write(marker); e != nil {
				c.Close()
				t.Fatal(e)
			}
			c.Close()
			deadline := time.NewTimer(time.Second)
			defer deadline.Stop()
			found := false
		observe:
			for {
				select {
				case p := <-packets:
					if bytes.Contains(p, marker) {
						found = true
						break observe
					}
				case <-deadline.C:
					break observe
				}
			}
			if dropped.Load() != 0 {
				t.Fatal("capture queue overflow")
			}
			if found != (action == "direct" || action == "fallback") {
				t.Fatalf("marker captured=%v for %s", found, action)
			}
		})
	}
}
