package engine_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/protocol/socks"
)

func TestRefreshUDPDrainsOldAssociation(t *testing.T) {
	if os.Getenv("HURDLY_UDP_DRAIN_INTEGRATION") != "1" {
		t.Skip("30-second isolated integration")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatal("container required")
	}
	ifaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range ifaces {
		if i.Name != "lo" {
			t.Fatalf("network-none required: %s", i.Name)
		}
	}
	a := startUDPProxyFixture(t)
	b := startAdditionalUDPProxy(t, a.EchoAddress)
	a.controlTimeout.Store(int64(90 * time.Second))
	b.controlTimeout.Store(int64(90 * time.Second))
	defer a.stop()
	defer b.stop()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "source.json")
	write := func(addr string) {
		if e := os.WriteFile(path, []byte("socks://"+addr), 0600); e != nil {
			t.Fatal(e)
		}
	}
	write(a.SOCKSAddress)
	t.Setenv("HURDLY_SOURCE_STATE_FILE", filepath.Join(dir, "state"))
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: path}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://" + a.EchoAddress, Bytes: 2}}, UDP: &config.HealthUDPProbe{Address: a.EchoAddress, Request: "probe", Expected: "probe", TimeoutMS: 1000}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}}}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(10 * time.Second)
	for {
		snap, e := rt.Snapshot("p")
		if e == nil && len(snap.Active) == 1 && snap.Active[0].UDPAvailable {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("UDP qualification: %+v error=%v source failures=%d associations=%d relayed=%d", snap, e, rt.SourceFailures(), a.Associations.Load(), a.Relayed.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}
	open := func() net.Conn {
		c, e := socks.NewClient(N.SystemDialer, M.ParseSocksaddr(addr), socks.Version5, "", "").DialContext(context.Background(), N.NetworkUDP, M.ParseSocksaddr(a.EchoAddress))
		if e != nil {
			t.Fatal(e)
		}
		return c
	}
	exchange := func(c net.Conn) error {
		_ = c.SetDeadline(time.Now().Add(time.Second))
		if _, e := c.Write([]byte("data")); e != nil {
			return e
		}
		buf := make([]byte, 16)
		n, e := c.Read(buf)
		if e != nil {
			return e
		}
		if string(buf[:n]) != "data" {
			return fmt.Errorf("unexpected reply %q", buf[:n])
		}
		return nil
	}
	old := open()
	defer old.Close()
	if err = exchange(old); err != nil {
		t.Fatal(err)
	}
	write(b.SOCKSAddress)
	if err = rt.RefreshSources(context.Background()); err != nil {
		t.Fatal(err)
	}
	fresh := open()
	defer fresh.Close()
	oldCount, newCount := a.Relayed.Load(), b.Relayed.Load()
	if err = exchange(old); err != nil {
		t.Fatalf("old before deadline: %v", err)
	}
	if err = exchange(fresh); err != nil {
		t.Fatalf("new: %v", err)
	}
	if a.Relayed.Load() <= oldCount || b.Relayed.Load() <= newCount {
		t.Fatal("flows did not traverse their respective exits")
	}
	time.Sleep(31 * time.Second)
	if err = exchange(old); err == nil {
		t.Fatal("old association survived drain deadline")
	}
	if err = exchange(fresh); err != nil {
		t.Fatalf("replacement lost: %v", err)
	}
}
