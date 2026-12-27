package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/management"
	"github.com/d1ys3nk0/hurdly-core/app/internal/policygate"
)

type managementPeer struct {
	version   policygate.Version
	prepared  atomic.Int64
	badCommit atomic.Bool
}

func (p *managementPeer) Recover(_ context.Context, epoch string) (policygate.Recovery, error) {
	return policygate.Recovery{Epoch: epoch, Committed: p.version}, nil
}

func (p *managementPeer) Prepare(_ context.Context, tx policygate.Transaction) (policygate.Receipt, error) {
	p.prepared.Add(1)
	return tx.Receipt, nil
}

func (p *managementPeer) Commit(_ context.Context, receipt policygate.Receipt) (policygate.Receipt, error) {
	if p.badCommit.Load() {
		receipt.ID = "stale"
		return receipt, nil
	}
	p.version = receipt.Next
	return receipt, nil
}

func TestManagedPolicyRequiresPeerCommit(t *testing.T) {
	free := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		return l.Addr().String()
	}
	proxyAddr, controlAddr := free(), free()
	dir := t.TempDir()
	tokenPath, path := filepath.Join(dir, "token"), filepath.Join(dir, "config.json")
	token := strings.Repeat("t", 32)
	if err := os.WriteFile(tokenPath, []byte(token), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_CONTROL_TOKEN_FILE", tokenPath)
	t.Setenv("HURDLY_CONTROL_ADDRESS", controlAddr)
	t.Setenv("HURDLY_OVERRIDES_FILE", filepath.Join(dir, "overrides.json"))
	writeConfig := func(action string) {
		t.Helper()
		content := fmt.Sprintf(`{"sources":[{"name":"s","path":"missing"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r","default_action":%q}],"listeners":[{"name":"l","type":"http","listen":%q,"pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`, action, proxyAddr)
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeConfig("direct")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	peer := new(managementPeer)
	runtime, stop, err := startManagedWithEnforcement(context.Background(), path, cfg, peer)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	defer stop()
	client, err := management.NewClient(controlAddr, token)
	if err != nil {
		t.Fatal(err)
	}
	request := func(method, path, body string) int {
		t.Helper()
		res, err := client.Do(context.Background(), method, path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res.StatusCode
	}
	if code := request("POST", "/v1/reload", ""); code != 200 || peer.prepared.Load() != 1 {
		t.Fatalf("unchanged reload should keep the active policy: %d", code)
	}
	writeConfig("block")
	if code := request("POST", "/v1/reload", ""); code != 200 || peer.prepared.Load() != 2 {
		t.Fatalf("reload did not transact: %d", code)
	}
	peer.badCommit.Store(true)
	if code := request("POST", "/v1/overrides", `{"policy":"r","rules":[{"ip":"192.0.2.1","action":"direct"}]}`); code < 400 || peer.prepared.Load() != 3 {
		t.Fatalf("override commit mismatch did not fail: %d", code)
	}
	if code := request("GET", "/v1/active-policy", ""); code != 501 {
		t.Fatalf("active policy reported success after failed commit: %d", code)
	}
	if code := request("POST", "/v1/reload", ""); code < 400 || peer.prepared.Load() != 3 {
		t.Fatalf("poisoned runtime accepted another reload: %d", code)
	}
}
