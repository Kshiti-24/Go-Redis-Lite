package server

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func TestResolvePathAndEncodings(t *testing.T) {
	dir := t.TempDir()
	if _, err := ResolvePath(dir, "missing.rdb"); err == nil {
		t.Fatalf("expected error for missing RDB file")
	}

	wantFile := []byte("sample-rdb")
	if err := os.WriteFile(filepath.Join(dir, "dump.rdb"), wantFile, 0644); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	gotFile, err := ResolvePath(dir, "dump.rdb")
	if err != nil || string(gotFile) != string(wantFile) {
		t.Fatalf("unexpected ResolvePath result: %q err=%v", string(gotFile), err)
	}

	// 6-bit length
	l6, encInt, _, pos, ok := readEncodedLength([]byte{0x05, 'a'}, 0)
	if !ok || encInt || l6 != 5 || pos != 1 {
		t.Fatalf("unexpected 6-bit decode: l=%d enc=%v pos=%d ok=%v", l6, encInt, pos, ok)
	}

	// 14-bit length (0x41, 0x02 => (1<<8)|2 = 258)
	l14, encInt, _, pos, ok := readEncodedLength([]byte{0x41, 0x02}, 0)
	if !ok || encInt || l14 != 258 || pos != 2 {
		t.Fatalf("unexpected 14-bit decode: l=%d enc=%v pos=%d ok=%v", l14, encInt, pos, ok)
	}

	// 32-bit length
	buf32 := []byte{0x80, 0, 0, 1, 0}
	l32, encInt, _, pos, ok := readEncodedLength(buf32, 0)
	if !ok || encInt || l32 != 256 || pos != 5 {
		t.Fatalf("unexpected 32-bit decode: l=%d enc=%v pos=%d ok=%v", l32, encInt, pos, ok)
	}

	// Encoded int8 (0xC0), int16 (0xC1), int32 (0xC2)
	s8, next, ok := readEncodedString([]byte{0xC0, 0xFB}, 0) // -5
	if !ok || s8 != "-5" || next != 2 {
		t.Fatalf("unexpected int8 string: %q next=%d ok=%v", s8, next, ok)
	}

	buf16 := []byte{0xC1, 0, 0}
	binary.LittleEndian.PutUint16(buf16[1:], 1234)
	s16, next, ok := readEncodedString(buf16, 0)
	if !ok || s16 != "1234" || next != 3 {
		t.Fatalf("unexpected int16 string: %q next=%d ok=%v", s16, next, ok)
	}

	buf32Int := []byte{0xC2, 0, 0, 0, 0}
	binary.LittleEndian.PutUint32(buf32Int[1:], 98765)
	s32, next, ok := readEncodedString(buf32Int, 0)
	if !ok || s32 != "98765" || next != 5 {
		t.Fatalf("unexpected int32 string: %q next=%d ok=%v", s32, next, ok)
	}
}

func TestReadRdbFileDataEntriesAndExpiry(t *testing.T) {
	h := NewHandler(NewStore())

	// Invalid header should be ignored safely.
	ReadRdbFileData([]byte("BADHEADER"), h)
	if len(h.store.Keys("*")) != 0 {
		t.Fatalf("expected no keys for bad RDB header")
	}

	var buf []byte
	buf = append(buf, []byte(constant.REDIS0011)...)
	// Metadata (0xFA): redis-ver -> 7.2.0
	buf = append(buf, 0xFA, 9)
	buf = append(buf, []byte("redis-ver")...)
	buf = append(buf, 5)
	buf = append(buf, []byte("7.2.0")...)
	// DB selector (0xFE) + resize table (0xFB)
	buf = append(buf, 0xFE, 0x00)
	buf = append(buf, 0xFB, 0x03, 0x00)

	// Live key without expiry
	buf = append(buf, 0x00, 4)
	buf = append(buf, []byte("city")...)
	buf = append(buf, 7)
	buf = append(buf, []byte("Lucknow")...)

	// Future ms expiry (0xFC)
	futureMs := uint64(time.Now().Add(5 * time.Second).UnixMilli())
	expFuture := make([]byte, 8)
	binary.LittleEndian.PutUint64(expFuture, futureMs)
	buf = append(buf, 0xFC)
	buf = append(buf, expFuture...)
	buf = append(buf, 0x00, 4)
	buf = append(buf, []byte("live")...)
	buf = append(buf, 3)
	buf = append(buf, []byte("yes")...)

	// Past sec expiry (0xFD) -> should be skipped
	pastSec := uint32(time.Now().Add(-1 * time.Hour).Unix())
	expPast := make([]byte, 4)
	binary.LittleEndian.PutUint32(expPast, pastSec)
	buf = append(buf, 0xFD)
	buf = append(buf, expPast...)
	buf = append(buf, 0x00, 7)
	buf = append(buf, []byte("expired")...)
	buf = append(buf, 3)
	buf = append(buf, []byte("old")...)

	// EOF opcode
	buf = append(buf, 0xFF)

	ReadRdbFileData(buf, h)

	if v, ok := h.store.Get("city"); !ok || v != "Lucknow" {
		t.Fatalf("expected city=Lucknow, got %q ok=%v", v, ok)
	}
	if v, ok := h.store.Get("live"); !ok || v != "yes" {
		t.Fatalf("expected live=yes, got %q ok=%v", v, ok)
	}
	if _, ok := h.store.Get("expired"); ok {
		t.Fatalf("expected expired key to be omitted")
	}
}
