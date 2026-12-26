package server

import (
	"sync"
	"testing"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func TestStoreStreamXAddAndXRange(t *testing.T) {
	s := NewStore()

	// Invalid / 0-0 IDs.
	if msg, ok := s.XAdd("s", "bad", []string{"k", "v"}); ok || msg == "" {
		t.Fatalf("expected invalid ID error, got %q ok=%v", msg, ok)
	}
	if msg, ok := s.XAdd("s", "0-0", []string{"k", "v"}); ok || msg == "" {
		t.Fatalf("expected 0-0 error, got %q ok=%v", msg, ok)
	}

	id1, ok := s.XAdd("s", "100-0", []string{"a", "1"})
	if !ok || id1 != "100-0" {
		t.Fatalf("unexpected XAdd 100-0: id=%q ok=%v", id1, ok)
	}
	// Smaller/equal ID must fail.
	if _, ok := s.XAdd("s", "100-0", []string{"a", "2"}); ok {
		t.Fatalf("expected duplicate ID to fail")
	}
	if _, ok := s.XAdd("s", "99-9", []string{"a", "2"}); ok {
		t.Fatalf("expected older ms ID to fail")
	}

	// Auto-seq on same ms.
	id2, ok := s.XAdd("s", "100-*", []string{"b", "2"})
	if !ok || id2 != "100-1" {
		t.Fatalf("expected 100-1, got %q ok=%v", id2, ok)
	}

	// Full auto ID (*).
	id3, ok := s.XAdd("s", "*", []string{"c", "3"})
	if !ok || id3 == "" {
		t.Fatalf("expected auto ID, got %q ok=%v", id3, ok)
	}

	// Range queries with -, +, partial seq, and bounds.
	all := s.XRange("s", "-", "+")
	if len(all) != 3 {
		t.Fatalf("expected 3 entries in XRange, got %d", len(all))
	}
	if all[0].Array[0].Str != "100-0" || all[1].Array[0].Str != "100-1" {
		t.Fatalf("unexpected order: %q, %q", all[0].Array[0].Str, all[1].Array[0].Str)
	}

	sub := s.XRange("s", "100", "100-1")
	if len(sub) != 2 {
		t.Fatalf("expected 2 entries for 100..100-1, got %d", len(sub))
	}

	empty := s.XRange("missing", "-", "+")
	if len(empty) != 0 {
		t.Fatalf("expected empty slice for missing stream, got %d", len(empty))
	}
}

func TestStoreXReadImmediateDollarAndBlockingTimeout(t *testing.T) {
	s := NewStore()
	if _, ok := s.XAdd("st", "10-0", []string{"msg", "hello"}); !ok {
		t.Fatalf("XAdd failed")
	}

	// Immediate read after 0-0.
	res, ok := s.XRead([]string{"st"}, []string{"0-0"}, false, 0)
	if !ok || len(res) != 1 {
		t.Fatalf("expected 1 stream result, got ok=%v len=%d", ok, len(res))
	}
	if res[0].Array[0].Type != constant.BulkStringType || res[0].Array[0].Str != "st" {
		t.Fatalf("unexpected stream key in XRead: %+v", res[0].Array[0])
	}

	// "$" resolves to latest ID, so immediate read returns empty.
	res, ok = s.XRead([]string{"st"}, []string{"$"}, false, 0)
	if !ok || len(res) != 0 {
		t.Fatalf("expected empty read for $, got ok=%v len=%d", ok, len(res))
	}

	// Blocking timeout on stream with no new entries.
	start := time.Now()
	res, ok = s.XRead([]string{"st"}, []string{"$"}, true, 35*time.Millisecond)
	if ok || len(res) != 0 {
		t.Fatalf("expected blocking timeout, got ok=%v len=%d", ok, len(res))
	}
	if time.Since(start) < 25*time.Millisecond {
		t.Fatalf("XRead returned too early: %v", time.Since(start))
	}
}

func TestStoreXReadBlockingWakeupAndRace(t *testing.T) {
	s := NewStore()

	var wg sync.WaitGroup
	done := make(chan bool, 1)

	wg.Add(1)
	go func() {
		defer wg.Done()
		res, ok := s.XRead([]string{"live"}, []string{"$"}, true, 2*time.Second)
		done <- ok && len(res) == 1
	}()

	// Wait until waiter is registered.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		n := len(s.streamWaiterCh["live"])
		s.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	if id, ok := s.XAdd("live", "200-0", []string{"event", "go"}); !ok || id != "200-0" {
		t.Fatalf("XAdd wakeup failed: id=%q ok=%v", id, ok)
	}

	wg.Wait()
	if !<-done {
		t.Fatalf("expected blocked XRead to wake with stream data")
	}

	// Concurrent XAdd + XRange + XRead race check.
	const workers = 8
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range 40 {
				entryID := "500-" + string(rune('a'+(id%4))) + "0" // invalid IDs skipped; use valid seq below
				_ = entryID
				key := "race:stream"
				s.mu.Lock()
				seq := len(s.streams[key]) + 1
				s.mu.Unlock()
				_, _ = s.XAdd(key, "1000-"+string(rune('0'+(seq%9+1)))+"0", []string{"w", "v"})
				_ = s.XRange(key, "-", "+")
				_, _ = s.XRead([]string{key}, []string{"0-0"}, false, 0)
				_ = i
			}
		}(w)
	}
	wg.Wait()
}
