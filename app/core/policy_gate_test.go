package core_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/core"
)

type policyPeer struct {
	t             *testing.T
	address       string
	epoch         string
	committed     core.PolicyVersion
	prepared      int
	recoveries    int
	refuseCommit  bool
	wrongPrepare  bool
	rejectPrepare bool
	beforeCommit  func()
}

func (p *policyPeer) Recover(_ context.Context, epoch string) (core.PolicyRecovery, error) {
	p.t.Helper()
	if epoch == "" || epoch == p.epoch {
		p.t.Fatal("recovery requires a fresh epoch")
	}
	p.epoch = epoch
	p.recoveries++
	return core.PolicyRecovery{Epoch: epoch, Committed: p.committed}, nil
}

func (p *policyPeer) Prepare(_ context.Context, tx core.PolicyTransaction) (core.PolicyReceipt, error) {
	p.t.Helper()
	p.prepared++
	if tx.Epoch != p.epoch || tx.ID == "" || tx.Previous != p.committed || tx.Next.Generation != p.committed.Generation+1 ||
		!strings.Contains(tx.Snapshot, tx.Next.Digest) {
		p.t.Fatalf("invalid prepared transaction: %+v", tx.Receipt)
	}
	if p.prepared == 1 {
		l, err := net.Listen("tcp", p.address)
		if err != nil {
			p.t.Fatal("Core listener started before preparation")
		}
		l.Close()
	}
	if p.rejectPrepare {
		return core.PolicyReceipt{}, core.ErrPolicyRejected
	}
	if p.wrongPrepare {
		tx.ID = "stale"
	}
	return tx.Receipt, nil
}

func (p *policyPeer) Commit(_ context.Context, receipt core.PolicyReceipt) (core.PolicyReceipt, error) {
	p.t.Helper()
	l, err := net.Listen("tcp", p.address)
	if err == nil {
		l.Close()
		p.t.Fatal("Core listener was not installed before commit")
	}
	if p.beforeCommit != nil {
		p.beforeCommit()
	}
	if p.refuseCommit {
		return core.PolicyReceipt{}, errors.New("commit failed")
	}
	p.committed = receipt.Next
	return receipt, nil
}

func TestEnforcedStartupRequiresPreparedCommit(t *testing.T) {
	cfg, _, addr := gatedConfig(t)
	peer := &policyPeer{t: t, address: addr}
	r, err := core.StartWithEnforcement(context.Background(), cfg, peer, "")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if peer.recoveries != 1 || peer.prepared != 1 || peer.committed.Generation != 1 {
		t.Fatalf("unexpected startup: %+v", peer)
	}
}

func gatedConfig(t *testing.T) (*core.Config, string, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	data := strings.ReplaceAll(`{"sources":[{"name":"s","path":"nodes.json"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"pool","sources":["s"],"health_profile":"h"}],"policies":[{"name":"p","default_action":"direct"}],"listeners":[{"name":"l","type":"http","allowed_sources":["127.0.0.0/8"],"listen":"LISTEN","pool":"pool","policy":"p"}]}`, "LISTEN", addr)
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := core.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return cfg, path, addr
}

func TestFailedOverrideCommitRequiresRestart(t *testing.T) {
	cfg, _, addr := gatedConfig(t)
	peer := &policyPeer{t: t, address: addr}
	path := filepath.Join(t.TempDir(), "overrides.json")
	r, err := core.StartWithEnforcement(context.Background(), cfg, peer, path)
	if err != nil {
		t.Fatal(err)
	}
	peer.refuseCommit = true
	rules := []core.PolicyRule{{IP: "192.0.2.1", Action: "block"}}
	if err := r.UpdateOverrides(context.Background(), "p", rules); err == nil {
		t.Fatal("accepted failed commit")
	}
	if peer.recoveries != 2 || peer.committed.Generation != 1 {
		t.Fatalf("failed commit did not revoke the epoch: %+v", peer)
	}
	if err := r.UpdateOverrides(context.Background(), "p", rules); err == nil || peer.prepared != 2 {
		t.Fatalf("poisoned runtime attempted another transaction: %v, %+v", err, peer)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed override remained persisted: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	peer.refuseCommit = false
	r, err = core.StartWithEnforcement(context.Background(), cfg, peer, path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if peer.recoveries != 3 || peer.committed.Generation != 2 {
		t.Fatalf("restart did not recover and prepare from committed generation: %+v", peer)
	}
}

func TestPreparedReceiptMismatchPreventsStartup(t *testing.T) {
	cfg, _, addr := gatedConfig(t)
	peer := &policyPeer{t: t, address: addr, wrongPrepare: true}
	r, err := core.StartWithEnforcement(context.Background(), cfg, peer, "")
	if err == nil {
		r.Close()
		t.Fatal("mismatched receipt started Core")
	}
	if peer.recoveries != 2 || peer.committed.Generation != 0 {
		t.Fatalf("mismatched receipt did not fence the epoch: %+v", peer)
	}
}

func TestEnforcedRoutesWaitForCommit(t *testing.T) {
	cfg, _, addr := gatedConfig(t)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer target.Close()
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{
		Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: addr}), DisableKeepAlives: true,
	}}
	routes := func() bool {
		resp, err := client.Get(target.URL)
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusNoContent
	}
	peer := &policyPeer{t: t, address: addr, beforeCommit: func() {
		if routes() {
			t.Error("routed before peer acknowledged commit")
		}
	}}
	r, err := core.StartWithEnforcement(context.Background(), cfg, peer, "")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if !routes() {
		t.Fatal("committed policy did not route")
	}
	peer.refuseCommit = true
	if err := r.UpdateOverrides(context.Background(), "p", []core.PolicyRule{{IP: "192.0.2.1", Action: "block"}}); err == nil {
		t.Fatal("accepted failed commit")
	}
	if routes() {
		t.Fatal("routed after failed commit")
	}
}

func TestRestartRejectsUncommittedOverrideDigest(t *testing.T) {
	cfg, _, addr := gatedConfig(t)
	peer := &policyPeer{t: t, address: addr}
	path := filepath.Join(t.TempDir(), "overrides.json")
	r, err := core.StartWithEnforcement(context.Background(), cfg, peer, path)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Close(); err != nil {
		t.Fatal(err)
	}
	// Model an interruption after the candidate override was persisted but
	// before the peer durably committed the transaction.
	if err := os.WriteFile(path, []byte(`{"p":[{"ip":"192.0.2.1","action":"block"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	n, err := core.StartWithEnforcement(context.Background(), cfg, peer, path)
	if err == nil {
		n.Close()
		t.Fatal("restart activated an override the peer never committed")
	}
	if peer.prepared != 1 || peer.committed.Generation != 1 {
		t.Fatalf("mismatched startup proceeded to prepare: %+v", peer)
	}
}

func TestRejectedPreparePreservesCommittedPolicy(t *testing.T) {
	cfg, _, addr := gatedConfig(t)
	peer := &policyPeer{t: t, address: addr}
	r, err := core.StartWithEnforcement(context.Background(), cfg, peer, "")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	rules := []core.PolicyRule{{IP: "192.0.2.1", Action: "block"}}
	peer.rejectPrepare = true
	if err := r.UpdateOverrides(context.Background(), "p", rules); !errors.Is(err, core.ErrPolicyRejected) {
		t.Fatalf("got %v, want policy rejection", err)
	}
	if peer.recoveries != 1 || peer.committed.Generation != 1 {
		t.Fatalf("validation rejection altered the active generation: %+v", peer)
	}
	peer.rejectPrepare = false
	if err := r.UpdateOverrides(context.Background(), "p", rules); err != nil || peer.committed.Generation != 2 {
		t.Fatalf("validation rejection fenced a later valid update: %v, %+v", err, peer)
	}
}

func TestCommitAcknowledgementSurvivesCancellation(t *testing.T) {
	cfg, _, addr := gatedConfig(t)
	peer := &policyPeer{t: t, address: addr}
	path := filepath.Join(t.TempDir(), "overrides.json")
	r, err := core.StartWithEnforcement(context.Background(), cfg, peer, path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	peer.beforeCommit = cancel
	if err := r.UpdateOverrides(ctx, "p", []core.PolicyRule{{IP: "192.0.2.1", Action: "block"}}); err != nil {
		t.Fatalf("durably acknowledged commit returned error: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("durably acknowledged override was rolled back: %v", err)
	}
}
