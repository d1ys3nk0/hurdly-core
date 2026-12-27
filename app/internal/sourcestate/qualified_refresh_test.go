package sourcestate

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestRejectedPreparationPreservesRestartSnapshot(t *testing.T) {
	var port atomic.Int32
	port.Store(1234)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintf(w, "http://127.0.0.1:%d", port.Load()) }))
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "state")
	inputs := []source.Input{{Name: "s", URL: server.URL}}
	opts := source.Options{Roots: roots}
	m, err := Open(path, inputs, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := m.Snapshot()
	port.Store(2345)
	if err := m.RefreshPrepared(context.Background(), func(nodes []source.Candidate) error {
		if len(nodes) != 1 || nodes[0].ID == before[0].ID {
			t.Error("prospective candidate did not change")
		}
		return errors.New("reject")
	}); err == nil {
		t.Fatal("rejected preparation accepted")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	server.Close()
	m, err = Open(path, inputs, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Refresh(context.Background()); err == nil {
		t.Fatal("offline fetch succeeded")
	}
	after := m.Snapshot()
	if len(after) != 1 || after[0].ID != before[0].ID {
		t.Fatal("last working snapshot lost")
	}
}
