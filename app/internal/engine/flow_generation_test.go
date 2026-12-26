package engine

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestFlowGenerationDrainsAndSeals(t *testing.T) {
	var closed atomic.Int32
	g := newFlowGeneration(func() error { closed.Add(1); return nil })
	release, ok := g.Acquire(func() { t.Error("drained flow aborted") })
	if !ok {
		t.Fatal("acquire")
	}
	g.Seal()
	if _, ok := g.Acquire(func() {}); ok {
		t.Fatal("sealed generation admitted flow")
	}
	done := make(chan error, 1)
	go func() { done <- g.Retire(context.Background()) }()
	select {
	case <-done:
		t.Fatal("retired with active flow")
	default:
	}
	release()
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("retirement did not finish")
	}
	if closed.Load() != 1 {
		t.Fatalf("batch closed %d times", closed.Load())
	}
}

func TestFlowGenerationDeadlineAborts(t *testing.T) {
	aborted := make(chan struct{}, 1)
	var closed atomic.Int32
	g := newFlowGeneration(func() error { closed.Add(1); return nil })
	release, ok := g.Acquire(func() { aborted <- struct{}{} })
	if !ok {
		t.Fatal("acquire")
	}
	g.Seal()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := g.Retire(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-aborted:
	case <-time.After(time.Second):
		t.Fatal("flow was not aborted")
	}
	release()
	if err := g.Retire(context.Background()); err != nil {
		t.Fatal(err)
	}
	if closed.Load() != 1 {
		t.Fatalf("batch closed %d times", closed.Load())
	}
}
