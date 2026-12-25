package server

import (
	"strconv"
	"time"
)

func (s *Store) Incr(key string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	entryVal, exists := s.data[key]
	if !exists || isEntryExpired(entryVal, now) {
		if exists {
			delete(s.data, key)
		}
		var expiresAt time.Time
		if exists {
			expiresAt = entryVal.expiresAt
		}
		s.data[key] = entry{
			val:       "1",
			expiresAt: expiresAt,
		}
		s.addOrUpdateKeyVersion(key)
		return 1, nil
	}
	num, err := strconv.ParseInt(entryVal.val, 10, 64)
	if err != nil {
		return 0, err
	}

	updatedVal := num + 1
	s.data[key] = entry{
		val:       strconv.FormatInt(updatedVal, 10),
		expiresAt: entryVal.expiresAt,
	}

	s.addOrUpdateKeyVersion(key)
	return updatedVal, nil
}