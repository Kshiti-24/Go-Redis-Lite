package server

import (
	"time"

	"github.com/kshiti-24/go-redis-lite/internal/helpers"
)

func (s *Store) Set(key string, val string, ttl time.Duration) {
	var exp time.Time
	if ttl > 0 {
		exp = time.Now().Add(ttl)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.addOrUpdateKeyVersion(key)
	s.data[key] = entry{val: val, expiresAt: exp}
}

func (s* Store) addOrUpdateKeyVersion(key string) {
	version, exists := s.currentKeyVersion[key]
	if exists {
		s.currentKeyVersion[key] = version + 1
	} else {
		s.currentKeyVersion[key] = 1
	}
}

func isEntryExpired(e entry, now time.Time) bool {
	return !e.expiresAt.IsZero() && now.After(e.expiresAt)
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entryVal, exists := s.data[key]
	if !exists {
		return "", false
	}

	if isEntryExpired(entryVal, time.Now()) {
		delete(s.data, key)
		return "", false
	}

	return entryVal.val, true
}

func (s *Store) findType(key string, now time.Time) (string, bool) {
	if val, exists := s.data[key]; exists {
		if !isEntryExpired(val, now) {
			return helpers.CheckType(val.val), true
		}
		return "", false
	}

	if list, exists := s.lists[key]; exists && len(list) > 0 {
		return "list", true
	}

	if stream, exists := s.streams[key]; exists && len(stream) > 0 {
		return "stream", true
	}

	return "none", true
}

func (s *Store) Type(key string) string {
	now := time.Now()

	s.mu.RLock()
	valType, resolved := s.findType(key, now)
	s.mu.RUnlock()

	if resolved {
		return valType
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now = time.Now()
	if val, exists := s.data[key]; exists && isEntryExpired(val, now) {
		delete(s.data, key)
	}

	valType, _ = s.findType(key, now)
	return valType
}