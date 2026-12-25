package server

import (
	"math/bits"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func (s *Store) Setbit(key string, offset int64, value int64) int64 {
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	var buf []byte
	var expiresAt time.Time

	if entryVal, exists := s.data[key]; exists {
		if isEntryExpired(entryVal, now) {
			delete(s.data, key)
		} else {
			buf = []byte(entryVal.val)
			expiresAt = entryVal.expiresAt
		}
	}

	byteIndex := int(offset / 8)
	if byteIndex >= len(buf) {
		grown := make([]byte, byteIndex+1)
		copy(grown, buf)
		buf = grown
	}

	bitMask := byte(1) << (7 - (offset % 8))
	var oldBit int64
	if (buf[byteIndex] & bitMask) != 0 {
		oldBit = 1
	}

	if value != 0 {
		buf[byteIndex] |= bitMask
	} else {
		buf[byteIndex] &^= bitMask
	}

	s.addOrUpdateKeyVersion(key)
	s.data[key] = entry{
		val:       string(buf),
		expiresAt: expiresAt,
	}

	return oldBit
}

func (s *Store) Getbit(key string, offset int64) int64 {
	now := time.Now()

	s.mu.RLock()
	entryVal, exists := s.data[key]
	if !exists {
		s.mu.RUnlock()
		return 0
	}
	if isEntryExpired(entryVal, now) {
		s.mu.RUnlock()
		s.mu.Lock()
		if cur, ok := s.data[key]; ok && isEntryExpired(cur, time.Now()) {
			delete(s.data, key)
		}
		s.mu.Unlock()
		return 0
	}

	val := entryVal.val
	s.mu.RUnlock()

	byteIndex := offset / 8
	if byteIndex >= int64(len(val)) {
		return 0
	}

	bitMask := byte(1) << (7 - (offset % 8))
	if (val[byteIndex] & bitMask) != 0 {
		return 1
	}
	return 0
}

func (s *Store) Strlen(key string) int64 {
	now := time.Now()

	s.mu.RLock()
	entryVal, exists := s.data[key]
	if !exists {
		s.mu.RUnlock()
		return 0
	}

	if isEntryExpired(entryVal, now) {
		s.mu.RUnlock()
		s.mu.Lock()
		if cur, ok := s.data[key]; ok && isEntryExpired(cur, time.Now()) {
			delete(s.data, key)
		}
		s.mu.Unlock()
		return 0
	}

	length := int64(len(entryVal.val))
	s.mu.RUnlock()
	return length
}

func (s *Store) Bitcount(key string, startIdx int64, endIdx int64) int64 {
	now := time.Now()

	s.mu.RLock()
	entryVal, exists := s.data[key]
	if !exists {
		s.mu.RUnlock()
		return 0
	}

	if isEntryExpired(entryVal, now) {
		s.mu.RUnlock()
		s.mu.Lock()
		if cur, ok := s.data[key]; ok && isEntryExpired(cur, time.Now()) {
			delete(s.data, key)
		}
		s.mu.Unlock()
		return 0
	}

	storedValue := entryVal.val
	s.mu.RUnlock()

	length := int64(len(storedValue))
	if length == 0 {
		return 0
	}

	if startIdx == -1 && endIdx == -1 {
		startIdx = 0
		endIdx = length - 1
	} else {
		if startIdx >= length || startIdx > endIdx {
			return 0
		}
		if endIdx >= length {
			endIdx = length - 1
		}
	}

	var bitcount int64
	for i := startIdx; i <= endIdx; i++ {
		bitcount += int64(bits.OnesCount8(storedValue[i]))
	}
	
	return bitcount
}

func (s *Store) Bitop(cmdType string, dest string, bitmaps []string) int64 {
	now := time.Now()

	s.mu.RLock()
	storedValues := make([]string, len(bitmaps))
	expiredKeys := make([]string, 0)
	maxLen := 0

	for i, key := range bitmaps {
		entryVal, exists := s.data[key]
		if !exists {
			storedValues[i] = ""
			continue
		}
		if isEntryExpired(entryVal, now) {
			expiredKeys = append(expiredKeys, key)
			storedValues[i] = ""
			continue
		}
		storedValues[i] = entryVal.val
		if len(entryVal.val) > maxLen {
			maxLen = len(entryVal.val)
		}
	}
	s.mu.RUnlock()

	if len(expiredKeys) > 0 {
		s.mu.Lock()
		checkNow := time.Now()
		for _, key := range expiredKeys {
			if cur, ok := s.data[key]; ok && isEntryExpired(cur, checkNow) {
				delete(s.data, key)
			}
		}
		s.mu.Unlock()
	}

	result := make([]byte, maxLen)
	if cmdType == constant.AND && len(storedValues) > 0 {
		for i := 0; i < maxLen; i++ {
			b := byte(0xFF)
			for _, val := range storedValues {
				if i < len(val) {
					b &= val[i]
				} else {
					b = 0
					break
				}
			}
			result[i] = b
		}
	} else {
		for i := 0; i < maxLen; i++ {
			b := byte(0x00)
			for _, val := range storedValues {
				if i < len(val) {
					b |= val[i]
				}
			}
			result[i] = b
		}
	}

	newVal := string(result)

	s.mu.Lock()
	s.data[dest] = entry{val: newVal}
	s.mu.Unlock()

	return int64(len(newVal))
}