package server

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"testing"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func TestStoreSetGetAndExpiry(t *testing.T) {
	t.Run("missing key", func(t *testing.T) {
		s := NewStore()
		val, ok := s.Get("missing")
		if ok || val != "" {
			t.Fatalf("expected missing key, got val=%q ok=%v", val, ok)
		}
	})

	t.Run("set without ttl persists and increments version", func(t *testing.T) {
		s := NewStore()
		s.Set("k", "v1", 0)
		if v1 := s.currentKeyVersion["k"]; v1 != 1 {
			t.Fatalf("expected version 1, got %d", v1)
		}

		s.Set("k", "v2", -5*time.Second)
		if v2 := s.currentKeyVersion["k"]; v2 != 2 {
			t.Fatalf("expected version 2, got %d", v2)
		}

		val, ok := s.Get("k")
		if !ok || val != "v2" {
			t.Fatalf("expected v2, got val=%q ok=%v", val, ok)
		}
	})

	t.Run("ttl expires and lazily deletes key", func(t *testing.T) {
		s := NewStore()
		s.Set("ephemeral", "temp", 35*time.Millisecond)

		val, ok := s.Get("ephemeral")
		if !ok || val != "temp" {
			t.Fatalf("expected temp before expiry, got val=%q ok=%v", val, ok)
		}

		time.Sleep(60 * time.Millisecond)

		val, ok = s.Get("ephemeral")
		if ok || val != "" {
			t.Fatalf("expected expired key to be evicted, got val=%q ok=%v", val, ok)
		}
		if _, exists := s.data["ephemeral"]; exists {
			t.Fatalf("expected expired key to be deleted from s.data")
		}
	})
}

func TestStoreType(t *testing.T) {
	s := NewStore()

	if got := s.Type("missing"); got != "none" {
		t.Fatalf("expected none, got %q", got)
	}

	s.lists["mylist"] = []string{"a"}
	if got := s.Type("mylist"); got != "list" {
		t.Fatalf("expected list, got %q", got)
	}

	s.streams["mystream"] = []streamEntry{{entryID: "1-0", data: map[string]string{"k": "v"}}}
	if got := s.Type("mystream"); got != "stream" {
		t.Fatalf("expected stream, got %q", got)
	}

	s.Set("expiring", "val", 25*time.Millisecond)
	time.Sleep(45 * time.Millisecond)
	if got := s.Type("expiring"); got != "none" {
		t.Fatalf("expected none after expiry, got %q", got)
	}
}

func TestStoreACLAndAuth(t *testing.T) {
	s := NewStore()

	if !s.IsDefaultNoPass() {
		t.Fatalf("expected default user to start with nopass=true")
	}
	if got := s.Whoami(""); got != constant.Default {
		t.Fatalf("expected default user for empty name, got %q", got)
	}
	if got := s.Whoami("unknown"); got != constant.Default {
		t.Fatalf("expected default user for unknown name, got %q", got)
	}

	defUser, ok := s.GetUser(constant.Default)
	if !ok || !defUser.Nopass || len(defUser.Passwords) != 0 {
		t.Fatalf("unexpected default user: %+v ok=%v", defUser, ok)
	}

	if err := s.SetUser(constant.Default, []string{">"}); err == nil {
		t.Fatalf("expected error for empty password rule")
	}

	if err := s.SetUser(constant.Default, []string{">mango-964"}); err != nil {
		t.Fatalf("SetUser failed: %v", err)
	}
	if s.IsDefaultNoPass() {
		t.Fatalf("expected nopass=false after setting password")
	}

	sum := sha256.Sum256([]byte("mango-964"))
	wantHash := hex.EncodeToString(sum[:])

	userCopy, ok := s.GetUser(constant.Default)
	if !ok || userCopy.Nopass || len(userCopy.Passwords) != 1 || userCopy.Passwords[0] != wantHash {
		t.Fatalf("unexpected user after password set: %+v ok=%v", userCopy, ok)
	}
	userCopy.Passwords[0] = "tampered"
	if !s.Auth(constant.Default, "mango-964") {
		t.Fatalf("expected Auth to succeed after mutating GetUser copy")
	}
	if s.Auth(constant.Default, "wrong") {
		t.Fatalf("expected Auth to fail for wrong password")
	}

	if err := s.SetUser(constant.Default, []string{">mango-964"}); err != nil {
		t.Fatalf("duplicate SetUser failed: %v", err)
	}
	userAfterDup, _ := s.GetUser(constant.Default)
	if len(userAfterDup.Passwords) != 1 {
		t.Fatalf("expected deduplicated passwords, got %d", len(userAfterDup.Passwords))
	}

	if err := s.SetUser(constant.Default, []string{"nopass"}); err != nil {
		t.Fatalf("nopass SetUser failed: %v", err)
	}
	if !s.IsDefaultNoPass() {
		t.Fatalf("expected nopass=true after nopass rule")
	}
	userAfterReset, _ := s.GetUser(constant.Default)
	if len(userAfterReset.Passwords) != 0 {
		t.Fatalf("expected passwords cleared on nopass, got %d", len(userAfterReset.Passwords))
	}
}

func TestStoreConcurrentRace(t *testing.T) {
	s := NewStore()
	const workers = 16
	const iters = 200

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			key := fmt.Sprintf("key:%d", id%4)
			for i := range iters {
				s.Set(key, fmt.Sprintf("val-%d-%d", id, i), 50*time.Millisecond)
				_, _ = s.Get(key)
				_ = s.Type(key)
				_ = s.Whoami(constant.Default)
				_ = s.IsDefaultNoPass()
			}
		}(w)
	}
	wg.Wait()
}
