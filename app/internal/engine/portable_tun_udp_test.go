package engine_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
)

func TestPortableTUNUDPPeer(t *testing.T) {
	if os.Getenv("HURDLY_TUN_UDP_PEER") != "1" {
		t.Skip("isolated peer only")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatal("container required")
	}
	c, err := net.ListenPacket("udp4", ":8091")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fmt.Println("UDP peer ready")
	buf := make([]byte, 128)
	for {
		n, addr, err := c.ReadFrom(buf)
		if err != nil {
			t.Fatal(err)
		}
		if string(buf[:n]) == "hurdly-tun-udp" {
			_, _ = c.WriteTo([]byte("peer-reply"), addr)
		}
	}
}

func TestPortableTUNUDP(t *testing.T) {
	peer := os.Getenv("HURDLY_TUN_TARGET")
	if peer == "" {
		t.Skip("isolated gateway only")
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
	for _, it := range interfaces {
		if it.Name != "lo" && it.Name != "eth0" {
			t.Fatalf("unexpected interface %s", it.Name)
		}
	}
	cfg := &config.Config{Policies: []config.Policy{{Name: "tun", DefaultAction: "direct"}}, Listeners: []config.Listener{{Name: "tun", Type: "tun", Pool: "p", Policy: "tun", TUNAddress: []string{"172.30.0.1/30"}, TUNRoutes: []string{peer + "/32"}}}}
	exchange := func() (string, error) {
		c, err := net.DialTimeout("udp4", net.JoinHostPort(peer, "8091"), time.Second)
		if err != nil {
			return "", err
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(time.Second))
		if _, err = c.Write([]byte("hurdly-tun-udp")); err != nil {
			return "", err
		}
		b := make([]byte, 128)
		n, err := c.Read(b)
		return string(b[:n]), err
	}
	instance, err := engine.StartPortable(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := exchange(); err == nil {
		instance.Close()
		t.Fatalf("disabled TUN UDP escaped: %q", got)
	}
	if err := instance.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Listeners[0].UDP = true
	instance, err = engine.StartPortable(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := exchange(); err != nil || got != "peer-reply" {
		instance.Close()
		t.Fatalf("enabled TUN UDP reply %q: %v", got, err)
	}
	if err := instance.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Policies[0].DefaultAction = "block"
	instance, err = engine.StartPortable(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close()
	if got, err := exchange(); err == nil {
		t.Fatalf("blocked TUN UDP escaped: %q", got)
	}
}
