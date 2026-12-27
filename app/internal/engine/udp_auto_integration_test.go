package engine_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"golang.org/x/net/dns/dnsmessage"
)

func udpAutoPort(t *testing.T, network string) int {
	t.Helper()
	if network == "udp" {
		c, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		return c.LocalAddr().(*net.UDPAddr).Port
	}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func udpAutoCertificate(t *testing.T) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(t.TempDir(), "cert.pem")
	keyPath := filepath.Join(t.TempDir(), "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

func udpAutoOrigin(t *testing.T, method string) (string, *atomic.Int64) {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	count := new(atomic.Int64)
	go func() {
		b := make([]byte, 2048)
		for {
			n, addr, err := conn.ReadFrom(b)
			if err != nil {
				return
			}
			count.Add(1)
			var response []byte
			switch method {
			case "stun":
				if n != 20 {
					continue
				}
				remote, ok := addr.(*net.UDPAddr)
				if !ok || remote.IP.To4() == nil {
					continue
				}
				response = append([]byte(nil), b[:n]...)
				binary.BigEndian.PutUint16(response, 0x0101)
				binary.BigEndian.PutUint16(response[2:], 12)
				attribute := make([]byte, 12)
				binary.BigEndian.PutUint16(attribute, 0x0020)
				binary.BigEndian.PutUint16(attribute[2:], 8)
				attribute[5] = 1
				binary.BigEndian.PutUint16(attribute[6:], uint16(remote.Port)^0x2112)
				binary.BigEndian.PutUint32(attribute[8:], binary.BigEndian.Uint32(remote.IP.To4())^0x2112a442)
				response = append(response, attribute...)
			case "dns":
				var message dnsmessage.Message
				if message.Unpack(b[:n]) != nil {
					continue
				}
				message.Header.Response = true
				response, err = message.Pack()
				if err != nil {
					continue
				}
			default:
				response = append([]byte(nil), b[:n]...)
			}
			_, _ = conn.WriteTo(response, addr)
		}
	}()
	return conn.LocalAddr().String(), count
}

func TestAutoUDPThroughProxyProtocols(t *testing.T) {
	for _, protocol := range []string{"vless", "hysteria2"} {
		t.Run(protocol, func(t *testing.T) {
			stun, stunCount := udpAutoOrigin(t, "stun")
			dns, dnsCount := udpAutoOrigin(t, "dns")
			echo, _ := udpAutoOrigin(t, "echo")
			httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
			defer httpServer.Close()
			port := udpAutoPort(t, "tcp")
			var inbound, link string
			if protocol == "vless" {
				inbound = fmt.Sprintf(`{"type":"vless","listen":"127.0.0.1","listen_port":%d,"users":[{"uuid":"11111111-1111-1111-1111-111111111111"}]}`, port)
				link = fmt.Sprintf("vless://11111111-1111-1111-1111-111111111111@127.0.0.1:%d", port)
			} else {
				port = udpAutoPort(t, "udp")
				cert, key := udpAutoCertificate(t)
				inbound = fmt.Sprintf(`{"type":"hysteria2","listen":"127.0.0.1","listen_port":%d,"users":[{"password":"test-password"}],"tls":{"enabled":true,"certificate_path":%q,"key_path":%q}}`, port, cert, key)
				link = fmt.Sprintf("hysteria2://test-password@127.0.0.1:%d?sni=localhost&insecure=1", port)
			}
			upstream, err := engine.Start(context.Background(), []byte(`{"inbounds":[`+inbound+`],"outbounds":[{"type":"direct","tag":"direct"}]}`))
			if err != nil {
				t.Fatal(err)
			}
			defer upstream.Close()
			path := filepath.Join(t.TempDir(), "subscription")
			if err := os.WriteFile(path, []byte(link), 0600); err != nil {
				t.Fatal(err)
			}
			listener := net.JoinHostPort("127.0.0.1", strconv.Itoa(udpAutoPort(t, "tcp")))
			cfg := &config.Config{
				Sources:        []config.Source{{Name: "s", Path: path}},
				HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: httpServer.URL, Bytes: 2}}, UDP: &config.HealthUDPProbe{Mode: "auto", Providers: []config.HealthUDPProvider{{ID: "stun", Method: "stun", Address: stun}, {ID: "dns", Method: "dns", Address: dns}}, TimeoutMS: 300, Rounds: 2, Successes: 2}}},
				Pools:          []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}},
				Policies:       []config.Policy{{Name: "r"}},
				Listeners:      []config.Listener{{Name: "l", Type: "socks5", Listen: listener, Pool: "p", Policy: "r", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}},
			}
			runtime, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.Close()
			deadline := time.Now().Add(5 * time.Second)
			for {
				snapshot, err := runtime.Snapshot("p")
				if err == nil && len(snapshot.UDPActive) == 1 && stunCount.Load() >= 2 && dnsCount.Load() >= 2 {
					if err := exchangeUDPAssociation(listener, echo); err != nil {
						t.Fatalf("user UDP through %s: %v", protocol, err)
					}
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("auto qualification through %s failed: snapshot=%+v stun=%d dns=%d err=%v", protocol, snapshot, stunCount.Load(), dnsCount.Load(), err)
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

func TestAutoUDPProbesNeverUseDirectFallback(t *testing.T) {
	stun, stunCount := udpAutoOrigin(t, "stun")
	dns, dnsCount := udpAutoOrigin(t, "dns")
	echo, _ := udpAutoOrigin(t, "echo")
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer httpServer.Close()
	path := filepath.Join(t.TempDir(), "subscription")
	proxyPort := udpAutoPort(t, "tcp")
	link := fmt.Sprintf("vless://11111111-1111-1111-1111-111111111111@127.0.0.1:%d", proxyPort)
	if err := os.WriteFile(path, []byte(link), 0600); err != nil {
		t.Fatal(err)
	}
	listenerPort := udpAutoPort(t, "tcp")
	for listenerPort == proxyPort {
		listenerPort = udpAutoPort(t, "tcp")
	}
	listener := net.JoinHostPort("127.0.0.1", strconv.Itoa(listenerPort))
	disabled := false
	cfg := &config.Config{
		Sources:        []config.Source{{Name: "s", Path: path}},
		HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: httpServer.URL, Bytes: 2}}, UDP: &config.HealthUDPProbe{Mode: "auto", Providers: []config.HealthUDPProvider{{ID: "stun", Method: "stun", Address: stun}, {ID: "dns", Method: "dns", Address: dns}}, TimeoutMS: 100, Rounds: 2, Successes: 2}}},
		Pools:          []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}},
		Policies:       []config.Policy{{Name: "r", Fallback: "direct", KillSwitch: &disabled}},
		Listeners:      []config.Listener{{Name: "l", Type: "socks5", Listen: listener, Pool: "p", Policy: "r", UDP: true, AllowedSources: []string{"127.0.0.0/8"}}},
	}
	runtime, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		snapshot, err := runtime.Snapshot("p")
		if err == nil && len(snapshot.UDPStatuses) == 1 && snapshot.UDPStatuses[0].Attempts > 0 {
			if len(snapshot.UDPActive) != 0 || stunCount.Load() != 0 || dnsCount.Load() != 0 {
				t.Fatalf("probes escaped candidate: %+v stun=%d dns=%d", snapshot, stunCount.Load(), dnsCount.Load())
			}
			if err := exchangeUDPAssociation(listener, echo); err != nil {
				t.Fatalf("user direct fallback: %v", err)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("probe did not finish: %+v err=%v", snapshot, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestAutoUDPTUN runs only in a disposable network namespace with NET_ADMIN.
func TestAutoUDPTUN(t *testing.T) {
	if os.Getenv("HURDLY_AUTO_UDP_TUN") != "1" {
		t.Skip("isolated TUN namespace only")
	}
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatal("container required")
	}
	for _, protocol := range []string{"vless", "hysteria2"} {
		t.Run(protocol, func(t *testing.T) {
			stun, _ := udpAutoOrigin(t, "stun")
			dns, _ := udpAutoOrigin(t, "dns")
			echo, echoCount := udpAutoOrigin(t, "echo")
			_, echoPort, err := net.SplitHostPort(echo)
			if err != nil {
				t.Fatal(err)
			}
			httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
			defer httpServer.Close()
			port := udpAutoPort(t, "tcp")
			var inbound, link string
			if protocol == "vless" {
				inbound = fmt.Sprintf(`{"type":"vless","listen":"127.0.0.1","listen_port":%d,"users":[{"uuid":"11111111-1111-1111-1111-111111111111"}]}`, port)
				link = fmt.Sprintf("vless://11111111-1111-1111-1111-111111111111@127.0.0.1:%d", port)
			} else {
				port = udpAutoPort(t, "udp")
				cert, key := udpAutoCertificate(t)
				inbound = fmt.Sprintf(`{"type":"hysteria2","listen":"127.0.0.1","listen_port":%d,"users":[{"password":"test-password"}],"tls":{"enabled":true,"certificate_path":%q,"key_path":%q}}`, port, cert, key)
				link = fmt.Sprintf("hysteria2://test-password@127.0.0.1:%d?sni=localhost&insecure=1", port)
			}
			serverJSON := `{"log":{"disabled":true},"inbounds":[` + inbound + `],"outbounds":[{"type":"direct","tag":"direct"}],"route":{"rules":[{"ip_cidr":"198.18.0.8/32","action":"route","outbound":"direct","override_address":"127.0.0.1"}]}}`
			upstream, err := engine.Start(context.Background(), []byte(serverJSON))
			if err != nil {
				t.Fatal(err)
			}
			defer upstream.Close()
			path := filepath.Join(t.TempDir(), "subscription")
			if err := os.WriteFile(path, []byte(link), 0600); err != nil {
				t.Fatal(err)
			}
			cfg := &config.Config{
				Sources:        []config.Source{{Name: "s", Path: path}},
				HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: httpServer.URL, Bytes: 2}}, UDP: &config.HealthUDPProbe{Mode: "auto", Providers: []config.HealthUDPProvider{{ID: "stun", Method: "stun", Address: stun}, {ID: "dns", Method: "dns", Address: dns}}, TimeoutMS: 500, Rounds: 2, Successes: 2}}},
				Pools:          []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}},
				Policies:       []config.Policy{{Name: "r"}},
				Listeners:      []config.Listener{{Name: "tun", Type: "tun", Pool: "p", Policy: "r", UDP: true, TUNAddress: []string{"172.30.0.1/30"}, TUNRoutes: []string{"198.18.0.8/32"}}},
			}
			runtime, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.Close()
			deadline := time.Now().Add(5 * time.Second)
			for {
				snapshot, err := runtime.Snapshot("p")
				if err == nil && len(snapshot.UDPActive) == 1 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("UDP qualification: %+v %v", snapshot, err)
				}
				time.Sleep(10 * time.Millisecond)
			}
			target := net.JoinHostPort("198.18.0.8", echoPort)
			conn, err := net.DialTimeout("udp4", target, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Write([]byte("hurdly-tun")); err != nil {
				t.Fatal(err)
			}
			reply := make([]byte, 32)
			n, err := conn.Read(reply)
			if err != nil || string(reply[:n]) != "hurdly-tun" || echoCount.Load() != 1 {
				t.Fatalf("TUN UDP reply=%q count=%d err=%v", reply[:n], echoCount.Load(), err)
			}
		})
	}
}
