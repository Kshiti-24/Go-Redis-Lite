package server

import (
	"fmt"
	"testing"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func BenchmarkStoreSet(b *testing.B) {
	s := NewStore()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		s.Set("bench:key", "bench-value", 0)
	}
}

func BenchmarkStoreSetParallel(b *testing.B) {
	s := NewStore()
	var keys [256]string
	for i := range keys {
		keys[i] = fmt.Sprintf("bench:p:%d", i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Set(keys[i&255], "bench-value", 0)
			i++
		}
	})
}

func BenchmarkStoreGetHit(b *testing.B) {
	s := NewStore()
	s.Set("bench:key", "bench-value", 0)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		val, ok := s.Get("bench:key")
		if !ok || val == "" {
			b.Fatal("expected hit")
		}
	}
}

func BenchmarkStoreGetHitParallel(b *testing.B) {
	s := NewStore()
	s.Set("bench:key", "bench-value", 0)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			val, ok := s.Get("bench:key")
			if !ok || val == "" {
				b.Fatal("expected hit")
			}
		}
	})
}

func BenchmarkStoreGetMiss(b *testing.B) {
	s := NewStore()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if val, ok := s.Get("bench:missing"); ok || val != "" {
			b.Fatal("expected miss")
		}
	}
}

func BenchmarkStoreGetExpiredMiss(b *testing.B) {
	s := NewStore()
	keys := make([]string, 256)
	for i := range keys {
		keys[i] = fmt.Sprintf("exp:%d", i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		key := keys[i&255]
		s.Set(key, "v", time.Nanosecond)
		_, _ = s.Get(key)
	}
}

func BenchmarkStoreAuth(b *testing.B) {
	s := NewStore()
	if err := s.SetUser(constant.Default, []string{">secret-pass"}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if !s.Auth(constant.Default, "secret-pass") {
			b.Fatal("expected auth success")
		}
	}
}

func BenchmarkStoreRPushLPop(b *testing.B) {
	s := NewStore()
	vals := []string{"v1", "v2"}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		s.RPush("bench:list", vals)
		_, _ = s.LPop("bench:list")
	}
}

func BenchmarkStoreZAddUpdate(b *testing.B) {
	s := NewStore()
	members := make([]string, 64)
	for i := range members {
		members[i] = fmt.Sprintf("member:%d", i)
		_, _ = s.ZAdd("bench:zs", float64(i), members[i])
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		m := members[i&63]
		_, _ = s.ZAdd("bench:zs", float64(i&1023), m)
	}
}

func BenchmarkStoreZRank(b *testing.B) {
	s := NewStore()
	members := make([]string, 256)
	for i := range members {
		members[i] = fmt.Sprintf("member:%d", i)
		_, _ = s.ZAdd("bench:zs", float64(i), members[i])
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		_ = s.ZRank("bench:zs", members[i&255])
	}
}

func BenchmarkStoreXAddXRange(b *testing.B) {
	s := NewStore()
	fields := []string{"k1", "v1", "k2", "v2"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		id := "1000-" + string(rune('0'+(i%9+1))) + "0"
		if i%9 == 0 {
			s = NewStore()
		}
		_, _ = s.XAdd("bench:stream", id, fields)
		_ = s.XRange("bench:stream", "-", "+")
	}
}

func BenchmarkStoreSetbitBitcount(b *testing.B) {
	s := NewStore()
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		offset := int64(i & 1023)
		_ = s.Setbit("bench:bm", offset, int64(i&1))
		if i&63 == 0 {
			_ = s.Bitcount("bench:bm", -1, -1)
		}
	}
}

func BenchmarkStoreGeosearch(b *testing.B) {
	s := NewStore()
	for i := range 128 {
		_ = s.Geoadd("bench:geo", 75.0+float64(i%16)*0.5, 22.0+float64(i%8)*0.7, "place:"+string(rune(i)))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_ = s.Geosearch("bench:geo", 80.9462, 26.8467, 500_000)
	}
}

func BenchmarkStoreIncr(b *testing.B) {
	s := NewStore()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := s.Incr("bench:counter"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreKeys(b *testing.B) {
	s := NewStore()
	for i := range 256 {
		s.Set("k:"+string(rune(i)), "v", 0)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_ = s.Keys("*")
	}
}

func BenchmarkParseRESPSet(b *testing.B) {
	raw := []byte("*3\r\n$3\r\nSET\r\n$7\r\nuser:42\r\n$5\r\nhello\r\n")
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, _, err := ParseRESP(raw, 0); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMakeReplicaData(b *testing.B) {
	args := []string{"user:42", "hello"}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_ = makeReplicaData("SET", args)
	}
}
