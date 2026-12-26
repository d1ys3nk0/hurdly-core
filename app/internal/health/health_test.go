package health

import (
	"context"
	"fmt"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type localOutbound struct{ adapter.Outbound }

func (localOutbound) DialContext(ctx context.Context, network string, address M.Socksaddr) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, network, address.String())
}
func TestCacheBoundsAndDisabled(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer server.Close()
	route, _ := NewRoute(localOutbound{})
	var err error
	m := new(Monitor)
	p := Profile{Name: "cache", Rounds: 1, Successes: 1, Targets: []Target{{Required: true, Probe: Probe{URL: server.URL, Status: 200, Bytes: 2, Timeout: time.Second}}}}
	if _, err = m.Evaluate(context.Background(), route, p, 0); err != nil || len(m.cache) != 0 {
		t.Fatalf("disabled cache: %v size %d", err, len(m.cache))
	}
	for i := 0; i < 1030; i++ {
		p.Targets[0].Probe.URL = fmt.Sprintf("%s/?n=%d", server.URL, i)
		if _, err = m.Evaluate(context.Background(), route, p, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if len(m.cache) > 1024 {
		t.Fatalf("cache grew to %d", len(m.cache))
	}
}
