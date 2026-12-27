package pool

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/candidateroute"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestVerifyActiveUsesFreshAdmittedProfile(t *testing.T) {
	var fail atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, b, e := w.(http.Hijacker).Hijack()
		if e != nil {
			return
		}
		defer c.Close()
		fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
		req, e := http.ReadRequest(bufio.NewReader(b))
		if e != nil {
			return
		}
		req.Body.Close()
		status := "200 OK"
		if fail.Load() {
			status = "503 Unavailable"
		}
		fmt.Fprintf(c, "HTTP/1.1 %s\r\nContent-Length: 1\r\n\r\nx", status)
	}))
	defer server.Close()
	nodes, e := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(server.URL)}}, source.Options{})
	if e != nil {
		t.Fatal(e)
	}
	batch, e := candidateroute.New(context.Background(), nodes)
	if e != nil {
		t.Fatal(e)
	}
	defer batch.Close()
	c := batch.Candidates()[0]
	p := new(Pool)
	cfg := Config{Minimum: 1, ActiveLimit: 1, Parallel: 1, SurveyTimeout: time.Second, Profile: profile()}
	if e = p.Survey(context.Background(), cfg, batch.Candidates()); e != nil {
		t.Fatal(e)
	}
	if e = p.VerifyActive(context.Background(), c); e != nil {
		t.Fatal(e)
	}
	proof, e := p.PrepareActive(context.Background(), c)
	if e != nil {
		t.Fatal(e)
	}
	if e = p.Survey(context.Background(), cfg, batch.Candidates()); e != nil {
		t.Fatal(e)
	}
	committed := false
	if e = proof.Commit(func() { committed = true }); e == nil || committed {
		t.Fatal("stale proof committed")
	}
	fail.Store(true)
	if e = p.VerifyActive(context.Background(), c); e == nil {
		t.Fatal("stale success accepted")
	}
	second, e := candidateroute.New(context.Background(), nodes)
	if e != nil {
		t.Fatal(e)
	}
	defer second.Close()
	fail.Store(false)
	proof, e = p.PrepareActive(context.Background(), c)
	if e != nil {
		t.Fatal(e)
	}
	if e = batch.Close(); e != nil {
		t.Fatal(e)
	}
	if e = proof.Commit(func() { committed = true }); e == nil || committed {
		t.Fatal("closed candidate committed")
	}
	if e = p.VerifyActive(context.Background(), second.Candidates()[0]); e == nil {
		t.Fatal("wrong generation accepted")
	}
}
