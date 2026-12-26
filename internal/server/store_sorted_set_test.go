package server

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestStoreZSetOperations(t *testing.T) {
	s := NewStore()

	if _, err := s.ZAdd("zs", math.NaN(), "a"); err == nil {
		t.Fatalf("expected error for NaN score")
	}
	if _, err := s.ZAdd("zs", math.Inf(1), "a"); err == nil {
		t.Fatalf("expected error for Inf score")
	}

	// WRONGTYPE checks.
	s.Set("strkey", "val", 0)
	if _, err := s.ZAdd("strkey", 1, "m"); err == nil {
		t.Fatalf("expected WRONGTYPE for string key")
	}
	s.Set("expkey", "val", 15*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	if _, err := s.ZAdd("expkey", 1, "m"); err != nil {
		t.Fatalf("expected expired key to allow ZAdd, got %v", err)
	}

	s.RPush("listkey", []string{"v"})
	if _, err := s.ZAdd("listkey", 1, "m"); err == nil {
		t.Fatalf("expected WRONGTYPE for list key")
	}

	s.streams["streamkey"] = []streamEntry{{entryID: "1-0", data: map[string]string{"a": "b"}}}
	if _, err := s.ZAdd("streamkey", 1, "m"); err == nil {
		t.Fatalf("expected WRONGTYPE for stream key")
	}

	// Add, tie-break lexicographically, update score, rank, range, score, rem.
	added, err := s.ZAdd("lb", 10, "b")
	if err != nil || added != 1 {
		t.Fatalf("unexpected ZAdd b: added=%d err=%v", added, err)
	}
	added, err = s.ZAdd("lb", 10, "a")
	if err != nil || added != 1 {
		t.Fatalf("unexpected ZAdd a: added=%d err=%v", added, err)
	}
	added, err = s.ZAdd("lb", 5, "c")
	if err != nil || added != 1 {
		t.Fatalf("unexpected ZAdd c: added=%d err=%v", added, err)
	}

	// Order should be: c(5), a(10), b(10).
	if rng := s.ZRange("lb", 0, -1); len(rng) != 3 || rng[0] != "c" || rng[1] != "a" || rng[2] != "b" {
		t.Fatalf("unexpected ZRange: %v", rng)
	}
	if s.ZRank("lb", "c") != 0 || s.ZRank("lb", "a") != 1 || s.ZRank("lb", "b") != 2 || s.ZRank("lb", "missing") != -1 {
		t.Fatalf("unexpected ZRank values")
	}
	if s.ZCard("lb") != 3 || s.ZScore("lb", "a") != "10" || s.ZScore("lb", "missing") != "" {
		t.Fatalf("unexpected ZCard/ZScore values")
	}

	// Update existing member score (added should be 0).
	added, err = s.ZAdd("lb", 20, "c")
	if err != nil || added != 0 {
		t.Fatalf("expected added=0 on update, got added=%d err=%v", added, err)
	}
	if rng := s.ZRange("lb", -2, -1); len(rng) != 2 || rng[0] != "b" || rng[1] != "c" {
		t.Fatalf("unexpected negative ZRange: %v", rng)
	}

	if rem := s.ZRem("lb", "missing"); rem != 0 {
		t.Fatalf("expected 0 for missing member, got %d", rem)
	}
	for _, m := range []string{"a", "b", "c"} {
		if rem := s.ZRem("lb", m); rem != 1 {
			t.Fatalf("expected rem=1 for %s, got %d", m, rem)
		}
	}
	if s.ZCard("lb") != 0 {
		t.Fatalf("expected ZCard 0 after removing all members")
	}
	if _, exists := s.zsets["lb"]; exists {
		t.Fatalf("expected empty zset deleted from s.zsets")
	}
}

func TestStoreZSetConcurrentRace(t *testing.T) {
	s := NewStore()
	const workers = 12
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			member := "m" + string(rune('a'+(id%6)))
			for i := range 100 {
				_, _ = s.ZAdd("race:zs", float64((id*100+i)%50), member)
				_ = s.ZRank("race:zs", member)
				_ = s.ZScore("race:zs", member)
				_ = s.ZCard("race:zs")
				_ = s.ZRange("race:zs", 0, -1)
				if i%7 == 0 {
					_ = s.ZRem("race:zs", member)
				}
			}
		}(w)
	}
	wg.Wait()
}
