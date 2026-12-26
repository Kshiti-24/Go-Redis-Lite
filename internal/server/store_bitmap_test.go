package server

import (
	"sync"
	"testing"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func TestStoreBitmapSetGetStrlenBitcountAndBitop(t *testing.T) {
	s := NewStore()

	// Missing key defaults.
	if s.Getbit("bm", 0) != 0 || s.Strlen("bm") != 0 || s.Bitcount("bm", -1, -1) != 0 {
		t.Fatalf("expected zero values for missing bitmap")
	}

	// Set bit 7 (MSB of byte 0) -> 0x80.
	if old := s.Setbit("bm", 7, 1); old != 0 {
		t.Fatalf("expected old bit 0, got %d", old)
	}
	if s.Getbit("bm", 7) != 1 || s.Strlen("bm") != 1 || s.Bitcount("bm", -1, -1) != 1 {
		t.Fatalf("unexpected state after Setbit(7, 1)")
	}

	// Grow to offset 16 (byte 2).
	if old := s.Setbit("bm", 16, 1); old != 0 {
		t.Fatalf("expected old bit 0 at offset 16, got %d", old)
	}
	if s.Strlen("bm") != 3 || s.Bitcount("bm", 0, 2) != 2 {
		t.Fatalf("unexpected len/bitcount after growth: len=%d cnt=%d", s.Strlen("bm"), s.Bitcount("bm", 0, 2))
	}

	// Clear bit 7.
	if old := s.Setbit("bm", 7, 0); old != 1 {
		t.Fatalf("expected old bit 1, got %d", old)
	}
	if s.Getbit("bm", 7) != 0 || s.Bitcount("bm", -1, -1) != 1 {
		t.Fatalf("expected bit 7 cleared")
	}

	// Bitop AND / OR across two keys.
	s.Setbit("b1", 0, 1) // 0x80
	s.Setbit("b1", 1, 1) // 0xC0
	s.Setbit("b2", 1, 1) // 0x40
	s.Setbit("b2", 2, 1) // 0x60

	if n := s.Bitop(constant.AND, "b_and", []string{"b1", "b2"}); n != 1 {
		t.Fatalf("expected AND len 1, got %d", n)
	}
	if s.Bitcount("b_and", -1, -1) != 1 || s.Getbit("b_and", 1) != 1 {
		t.Fatalf("unexpected AND result")
	}

	if n := s.Bitop(constant.OR, "b_or", []string{"b1", "b2"}); n != 1 {
		t.Fatalf("expected OR len 1, got %d", n)
	}
	if s.Bitcount("b_or", -1, -1) != 3 {
		t.Fatalf("unexpected OR bitcount: %d", s.Bitcount("b_or", -1, -1))
	}

	// Lazy expiry on Getbit / Strlen / Bitcount.
	s.Set("bm_exp", "\xFF", 25*time.Millisecond)
	time.Sleep(45 * time.Millisecond)
	if s.Getbit("bm_exp", 0) != 0 || s.Strlen("bm_exp") != 0 || s.Bitcount("bm_exp", -1, -1) != 0 {
		t.Fatalf("expected expired bitmap to read as empty")
	}
}

func TestStoreBitmapConcurrentRace(t *testing.T) {
	s := NewStore()
	const workers = 10
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range 100 {
				offset := int64((id*17 + i) % 128)
				_ = s.Setbit("race:bm", offset, int64(i%2))
				_ = s.Getbit("race:bm", offset)
				_ = s.Strlen("race:bm")
				_ = s.Bitcount("race:bm", -1, -1)
			}
		}(w)
	}
	wg.Wait()
}
