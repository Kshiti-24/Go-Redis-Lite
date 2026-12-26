package server

import (
	"testing"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func TestStoreKeysAndConfig(t *testing.T) {
	s := NewStore()
	s.Set("alpha", "1", 0)
	s.Set("beta", "2", 0)
	s.Set("temp", "3", 25*time.Millisecond)
	time.Sleep(45 * time.Millisecond)

	all := s.Keys("*")
	if len(all) != 2 {
		t.Fatalf("expected 2 live keys, got %v", all)
	}
	exact := s.Keys("alpha")
	if len(exact) != 1 || exact[0] != "alpha" {
		t.Fatalf("expected [alpha], got %v", exact)
	}

	flags := FlagEntry{
		Dir:            "/tmp/data",
		Dbfilename:     "dump.rdb",
		Appendonly:     "yes",
		Appenddirname:  "appendonlydir",
		Appendfilename: "appendonly.aof",
		Appendfsync:    "always",
	}

	cases := []struct {
		param string
		want  string
	}{
		{constant.DIR, "/tmp/data"},
		{constant.DBFILENAME, "dump.rdb"},
		{constant.APPENDONLY, "yes"},
		{constant.APPENDDIRNAME, "appendonlydir"},
		{constant.APPENDFILENAME, "appendonly.aof"},
		{constant.APPENDFSYNC, "always"},
	}

	for _, tc := range cases {
		resp := s.Config([]string{"CONFIG", tc.param}, flags)
		if len(resp.Array) != 2 || resp.Array[1].Str != tc.want {
			t.Fatalf("CONFIG %s: got %+v, want %q", tc.param, resp, tc.want)
		}
	}

	unknown := s.Config([]string{"CONFIG", "unknown"}, flags)
	if len(unknown.Array) != 0 {
		t.Fatalf("expected empty array for unknown CONFIG param, got %+v", unknown)
	}
}
