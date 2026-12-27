package engine_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestUDPOnlyProxyRoutesAlongsideTCPOnlyProxy(t *testing.T) {
	udp := startUDPProxyFixture(t)
	udp.rejectTCP.Store(true)
	tcp := startAdditionalUDPProxy(t, udp.EchoAddress)
	tcp.rejectUDP.Store(true)
	input := "socks://" + udp.SOCKSAddress + "\nsocks://" + tcp.SOCKSAddress
	nodes, err := source.Import(context.Background(), []source.Input{{Name: "s", Data: []byte(input)}}, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "nodes")
	if err := os.WriteFile(path, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{
		Sources: []config.Source{{Name: "s", Path: path}},
		HealthProfiles: []config.HealthProfile{{
			Name: "h", Rounds: 1, Successes: 1,
			Targets: []config.HealthTarget{{URL: "http://" + udp.EchoAddress, Bytes: 2}},
			UDP:     &config.HealthUDPProbe{Address: udp.EchoAddress, Request: "probe", Expected: "probe", TimeoutMS: 100},
		}},
		Pools:     []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h", ActiveLimit: 1}},
		Policies:  []config.Policy{{Name: "r"}},
		Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}},
	}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		snapshot, err := rt.Snapshot("p")
		if err == nil && snapshot.Complete && len(snapshot.Active) == 1 {
			if snapshot.Active[0].ID == nodes[0].ID {
				t.Fatal("UDP-only proxy qualified for TCP")
			}
			if exchangeUDPAssociation(addr, udp.EchoAddress) == nil {
				if udp.Relayed.Load() < 2 || tcp.Relayed.Load() != 0 {
					t.Fatal("UDP probe and user flow did not both use the UDP-only proxy")
				}
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("UDP flow could not use the UDP-only proxy: %+v", snapshot)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAutoUDPReadmitsAfterQualificationExpires(t *testing.T) {
	exit := startUDPProxyFixture(t)
	exit.stunReplies.Store(true)
	path := filepath.Join(t.TempDir(), "nodes")
	if err := os.WriteFile(path, []byte("socks://"+exit.SOCKSAddress), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	cfg := &config.Config{
		Sources: []config.Source{{Name: "s", Path: path}},
		HealthProfiles: []config.HealthProfile{{
			Name: "h", Rounds: 1, Successes: 1,
			Targets: []config.HealthTarget{{URL: "http://" + exit.EchoAddress, Bytes: 2}},
			UDP: &config.HealthUDPProbe{
				Mode: "auto", Strategies: []string{"stun"}, TimeoutMS: 75, IntervalSeconds: 1,
				Providers: []config.HealthUDPProvider{{ID: "local", Method: "stun", Address: exit.EchoAddress}},
			},
		}},
		Pools:     []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}},
		Policies:  []config.Policy{{Name: "r"}},
		Listeners: []config.Listener{{Name: "l", Type: "socks5", Listen: addr, Pool: "p", Policy: "r", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}},
	}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	wait := func(state string, eligible bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			snapshot, err := rt.Snapshot("p")
			if err == nil && len(snapshot.Active) == 1 && len(snapshot.UDPStatuses) == 1 &&
				snapshot.UDPStatuses[0].State == state && (len(snapshot.UDPActive) == 1) == eligible {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("waiting for UDP %s: %+v", state, snapshot)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	wait("qualified", true)
	if err := exchangeUDPAssociation(addr, exit.EchoAddress); err != nil {
		t.Fatalf("initial proxy UDP: %v", err)
	}
	exit.stunReplies.Store(false)
	wait("degraded", true)
	wait("excluded", false)
	if err := exchangeUDPAssociation(addr, exit.EchoAddress); err == nil || rt.BlockedUDP("p") != 1 {
		t.Fatalf("expired UDP admission did not block a new flow, blocked=%d", rt.BlockedUDP("p"))
	}
	exit.stunReplies.Store(true)
	wait("qualified", true)
	if err := exchangeUDPAssociation(addr, exit.EchoAddress); err != nil {
		t.Fatalf("restored proxy UDP: %v", err)
	}
}
