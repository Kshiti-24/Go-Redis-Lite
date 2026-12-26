package server

import (
	"sync"
	"testing"
	"time"
)

func TestStoreIncrAndOptimisticLocking(t *testing.T) {
	s := NewStore()

	// Missing key starts at 1.
	v, err := s.Incr("counter")
	if err != nil || v != 1 {
		t.Fatalf("expected 1, got v=%d err=%v", v, err)
	}
	v, err = s.Incr("counter")
	if err != nil || v != 2 {
		t.Fatalf("expected 2, got v=%d err=%v", v, err)
	}

	// Non-numeric value returns error.
	s.Set("str", "abc", 0)
	if _, err := s.Incr("str"); err == nil {
		t.Fatalf("expected error incrementing non-numeric key")
	}

	// Expired key resets to 1.
	s.Set("exp_num", "99", 25*time.Millisecond)
	time.Sleep(45 * time.Millisecond)
	v, err = s.Incr("exp_num")
	if err != nil || v != 1 {
		t.Fatalf("expected 1 after expiry, got v=%d err=%v", v, err)
	}

	// validateWatchedKeys checks exact version match.
	h := &Handler{store: s}
	tx := NewTxSession()
	s.mu.RLock()
	tx.watchedKeys["counter"] = s.currentKeyVersion["counter"]
	s.mu.RUnlock()

	if !h.validateWatchedKeys(tx) {
		t.Fatalf("expected watched key to be valid before mutation")
	}

	_, _ = s.Incr("counter")
	if h.validateWatchedKeys(tx) {
		t.Fatalf("expected watched key validation to fail after mutation")
	}
}

func TestStoreIncrConcurrentRace(t *testing.T) {
	s := NewStore()
	const workers = 12
	const iters = 100

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for range iters {
				if _, err := s.Incr("race:counter"); err != nil {
					t.Errorf("unexpected Incr error: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	val, ok := s.Get("race:counter")
	if !ok || val != "1200" {
		t.Fatalf("expected 1200, got val=%q ok=%v", val, ok)
	}
}
