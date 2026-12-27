package candidateroute

import (
	"bufio"
	"context"
	"fmt"
	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestImportedCandidatesReachTheirOwnOutbound(t *testing.T) {
	makeProxy := func(marker string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "CONNECT" {
				http.Error(w, "expected CONNECT", 400)
				return
			}
			c, b, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}
			defer c.Close()
			fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			req, err := http.ReadRequest(bufio.NewReader(b))
			if err != nil {
				return
			}
			req.Body.Close()
			fmt.Fprintf(c, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(marker), marker)
		}))
	}
	a, b := makeProxy("a"), makeProxy("bb")
	defer a.Close()
	defer b.Close()
	data := strings.Replace(a.URL, "http://", "http://", 1) + "\n" + b.URL
	nodes, err := source.Import(context.Background(), []source.Input{{Name: "fixture", Data: []byte(data)}}, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := New(context.Background(), nodes)
	if err != nil {
		t.Fatal(err)
	}
	defer batch.Close()
	candidates := batch.Candidates()
	if len(candidates) != 2 {
		t.Fatal(len(candidates))
	}
	for i, c := range candidates {
		p := health.Profile{Name: "fixture", Rounds: 1, Successes: 1, Targets: []health.Target{{Required: true, Probe: health.Probe{URL: "http://fixture.test", Status: 200, Bytes: int64(i + 1), Timeout: time.Second}}}}
		d, e := new(health.Monitor).Evaluate(context.Background(), c.Route(), p, 0)
		if e != nil || !d.Eligible || c.ID() != nodes[i].ID {
			t.Fatalf("candidate %d: %+v %v", i, d, e)
		}
	}
	nodes[0].ID = nodes[1].ID
	if _, err = New(context.Background(), nodes); err == nil {
		t.Fatal("mismatched identity accepted")
	}
}
