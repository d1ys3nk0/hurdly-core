package pool

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestEligibilityBindsActiveMemberToOpenBatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, b, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		fmt.Fprint(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		req, err := http.ReadRequest(bufio.NewReader(b))
		if err != nil {
			return
		}
		req.Body.Close()
		fmt.Fprint(conn, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx")
	}))
	defer server.Close()
	nodes, err := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(server.URL)}}, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	first, err := candidateroute.New(context.Background(), nodes)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := candidateroute.New(context.Background(), nodes)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	p := new(Pool)
	cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: profile()}
	if err = p.Survey(context.Background(), cfg, first.Candidates()); err != nil {
		t.Fatal(err)
	}
	if !p.Eligible(first.Candidates()[0]) || p.Eligible(second.Candidates()[0]) {
		t.Fatal("wrong generation eligibility")
	}
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	if p.Eligible(first.Candidates()[0]) {
		t.Fatal("closed batch eligible")
	}
}
