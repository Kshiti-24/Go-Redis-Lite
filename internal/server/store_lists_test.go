package server

import (
	"sync"
	"testing"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func TestStoreListPushPopRangeLen(t *testing.T) {
	s := NewStore()

	if got := s.LLen("missing"); got != 0 {
		t.Fatalf("expected len 0, got %d", got)
	}
	if got := s.LRange("missing", 0, -1); len(got) != 0 {
		t.Fatalf("expected empty range, got %d", len(got))
	}

	if got := s.RPush("list1", []string{"a", "b"}); got != 2 {
		t.Fatalf("expected len 2, got %d", got)
	}
	if got := s.LPush("list1", []string{"x", "y"}); got != 4 {
		t.Fatalf("expected len 4, got %d", got)
	}

	// LPush reverses input order before prepending: ["y", "x", "a", "b"].
	got := s.LRange("list1", 0, -1)
	want := []string{"y", "x", "a", "b"}
	if len(got) != len(want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
	for i := range want {
		if got[i].Type != constant.BulkStringType || got[i].Str != want[i] {
			t.Fatalf("idx %d: expected %q, got %+v", i, want[i], got[i])
		}
	}

	// Negative / out-of-bounds ranges.
	if r := s.LRange("list1", -2, -1); len(r) != 2 || r[0].Str != "a" || r[1].Str != "b" {
		t.Fatalf("unexpected negative range: %+v", r)
	}
	if r := s.LRange("list1", 10, 20); len(r) != 0 {
		t.Fatalf("expected empty out-of-bounds range, got %+v", r)
	}
	if r := s.LRange("list1", 3, 1); len(r) != 0 {
		t.Fatalf("expected empty inverted range, got %+v", r)
	}

	// LPopCount partial and full removal.
	popped, ok := s.LPopCount("list1", 2)
	if !ok || len(popped) != 2 || popped[0].Str != "y" || popped[1].Str != "x" {
		t.Fatalf("unexpected LPopCount: %+v ok=%v", popped, ok)
	}
	if s.LLen("list1") != 2 {
		t.Fatalf("expected len 2 after LPopCount, got %d", s.LLen("list1"))
	}

	if _, ok := s.LPopCount("list1", 0); ok {
		t.Fatalf("expected false for count=0")
	}

	val, ok := s.LPop("list1")
	if !ok || val != "a" {
		t.Fatalf("expected 'a', got %q ok=%v", val, ok)
	}
	val, ok = s.LPop("list1")
	if !ok || val != "b" {
		t.Fatalf("expected 'b', got %q ok=%v", val, ok)
	}
	if _, ok := s.LPop("list1"); ok {
		t.Fatalf("expected false on empty list")
	}
	if _, exists := s.lists["list1"]; exists {
		t.Fatalf("expected empty list key deleted from s.lists")
	}
}

func TestStoreBLPopImmediateAndTimeout(t *testing.T) {
	s := NewStore()
	s.RPush("q", []string{"first"})

	val, ok := s.BLPop("q", 100*time.Millisecond)
	if !ok || val != "first" {
		t.Fatalf("expected immediate 'first', got %q ok=%v", val, ok)
	}

	start := time.Now()
	val, ok = s.BLPop("empty", 35*time.Millisecond)
	if ok || val != "" {
		t.Fatalf("expected timeout miss, got %q ok=%v", val, ok)
	}
	if time.Since(start) < 25*time.Millisecond {
		t.Fatalf("BLPop returned too early: %v", time.Since(start))
	}
	if _, exists := s.waiters["empty"]; exists {
		t.Fatalf("expected timed-out waiter removed from s.waiters")
	}
}

func TestStoreBLPopFIFOAndConcurrentRace(t *testing.T) {
	s := NewStore()

	var wg sync.WaitGroup
	results := make([]string, 2)

	waitForQueueLen := func(want int) {
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			s.mu.Lock()
			n := len(s.waiters["fifo"])
			s.mu.Unlock()
			if n >= want {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("timed out waiting for %d waiters in s.waiters[fifo]", want)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		val, ok := s.BLPop("fifo", 2*time.Second)
		if !ok {
			t.Errorf("waiter 0 timed out")
			return
		}
		results[0] = val
	}()
	waitForQueueLen(1)

	wg.Add(1)
	go func() {
		defer wg.Done()
		val, ok := s.BLPop("fifo", 2*time.Second)
		if !ok {
			t.Errorf("waiter 1 timed out")
			return
		}
		results[1] = val
	}()
	waitForQueueLen(2)

	s.RPush("fifo", []string{"msg-1", "msg-2"})
	wg.Wait()

	if results[0] != "msg-1" || results[1] != "msg-2" {
		t.Fatalf("expected FIFO delivery [msg-1 msg-2], got %v", results)
	}

	// Mixed concurrent push/pop/range/len race check.
	const workers = 12
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for range 100 {
				s.RPush("race:list", []string{"x"})
				s.LPush("race:list", []string{"y"})
				_ = s.LLen("race:list")
				_ = s.LRange("race:list", 0, -1)
				_, _ = s.LPop("race:list")
			}
			_ = id
		}(w)
	}
	wg.Wait()
}
