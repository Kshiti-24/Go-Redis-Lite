package server

import (
	"os"
	"path/filepath"
	"testing"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func TestIsWriteCommand(t *testing.T) {
	for _, cmd := range []string{
		constant.SET, constant.RPUSH, constant.LPUSH, constant.LPOP,
		constant.BLPOP, constant.XADD, constant.ZADD, constant.ZREM,
		constant.SETBIT, constant.BITOP, constant.GEOADD, constant.INCR,
	} {
		if !isWriteCommand(cmd) {
			t.Fatalf("expected %s to be a write command", cmd)
		}
	}
	if isWriteCommand("GET") {
		t.Fatalf("expected GET not to be a write command")
	}
}

func TestAppendAOFAndReplay(t *testing.T) {
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")

	h := &Handler{
		store:   NewStore(),
		aofPath: aofPath,
	}
	flags := FlagEntry{
		Appendonly:  "yes",
		Appendfsync: "always",
	}

	if err := h.appendAOF(flags, []string{"SET", "k1", "v1"}); err != nil {
		t.Fatalf("appendAOF failed: %v", err)
	}
	if err := h.appendAOF(flags, []string{"INCR", "num"}); err != nil {
		t.Fatalf("appendAOF INCR failed: %v", err)
	}

	info, err := os.Stat(aofPath)
	if err != nil || info.Size() == 0 {
		t.Fatalf("expected non-empty AOF file, info=%+v err=%v", info, err)
	}

	// Disabled AOF should be a no-op.
	disabledFlags := FlagEntry{Appendonly: "no"}
	if err := h.appendAOF(disabledFlags, []string{"SET", "k2", "v2"}); err != nil {
		t.Fatalf("expected nil error when appendonly=no, got %v", err)
	}

	// Replay into a fresh store/handler.
	replayHandler := &Handler{store: NewStore()}
	if err := replayHandler.ReplayAOF(aofPath, FlagEntry{}); err != nil {
		t.Fatalf("ReplayAOF failed: %v", err)
	}

	if val, ok := replayHandler.store.Get("k1"); !ok || val != "v1" {
		t.Fatalf("expected k1=v1 after replay, got %q ok=%v", val, ok)
	}
	if val, ok := replayHandler.store.Get("num"); !ok || val != "1" {
		t.Fatalf("expected num=1 after replay, got %q ok=%v", val, ok)
	}
}
