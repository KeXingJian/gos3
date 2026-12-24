package catalog

import (
	"testing"
	"time"
)

// testBatchStore 在内存 testStore 上模拟事务型后端（PostgreSQL）。
type testBatchStore struct {
	*testStore
}

func (s *testBatchStore) BeginBatch() error  { return nil }
func (s *testBatchStore) CommitBatch() error { return nil }

func newBatchTestEngine() *Engine {
	return &Engine{
		store:     &testBatchStore{testStore: newTestStore()},
		applyQ:    make(chan Event, applyBatchMax),
		applyStop: make(chan struct{}),
	}
}

// TestCollectApplyBatchLingerWhenEmpty 队列为空时，事务型后端会短等 lingered 窗口再返回。
func TestCollectApplyBatchLingerWhenEmpty(t *testing.T) {
	e := newBatchTestEngine()
	start := time.Now()
	evs := e.collectApplyBatch(Event{})
	if len(evs) != 1 {
		t.Fatalf("len=%d, want 1", len(evs))
	}
	if elapsed := time.Since(start); elapsed < applyBatchLinger/2 {
		t.Fatalf("returned after %v, want linger ~%v", elapsed, applyBatchLinger)
	}
}

// TestCollectApplyBatchLingerCoalescesArrivals linger 窗口内到达的事件会并入同一批。
func TestCollectApplyBatchLingerCoalescesArrivals(t *testing.T) {
	e := newBatchTestEngine()
	go func() {
		time.Sleep(200 * time.Microsecond)
		e.applyQ <- Event{}
		e.applyQ <- Event{}
	}()
	evs := e.collectApplyBatch(Event{})
	if len(evs) != 3 {
		t.Fatalf("len=%d, want 3 (first + 2 arrivals within linger)", len(evs))
	}
}

// TestCollectApplyBatchFullReturnsImmediately 队列里已攒满一批时不再等待 linger。
func TestCollectApplyBatchFullReturnsImmediately(t *testing.T) {
	e := newBatchTestEngine()
	for i := 0; i < applyBatchMax-1; i++ {
		e.applyQ <- Event{}
	}
	evs := e.collectApplyBatch(Event{})
	if len(evs) != applyBatchMax {
		t.Fatalf("len=%d, want %d", len(evs), applyBatchMax)
	}
}

// TestCollectApplyBatchNonBatchStoreSkipsLinger 进程内后端（LSM/btree）不攒批、不等 linger。
func TestCollectApplyBatchNonBatchStoreSkipsLinger(t *testing.T) {
	e := &Engine{
		store:     newTestStore(),
		applyQ:    make(chan Event, applyBatchMax),
		applyStop: make(chan struct{}),
	}
	start := time.Now()
	evs := e.collectApplyBatch(Event{})
	if len(evs) != 1 {
		t.Fatalf("len=%d, want 1", len(evs))
	}
	if elapsed := time.Since(start); elapsed >= applyBatchLinger {
		t.Fatalf("non-batch store waited %v, should skip linger", elapsed)
	}
}
