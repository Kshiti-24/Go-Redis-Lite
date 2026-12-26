package server

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

func (s *Store) ZAdd(key string, score float64, member string) (int64, error) {
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return 0, fmt.Errorf("ERR resulting score is not a number (NaN or Inf)")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if e, ok := s.data[key]; ok && (e.expiresAt.IsZero() || time.Now().Before(e.expiresAt)) {
		return 0, fmt.Errorf("WRONGTYPE Operation against a key holding the wrong kind of value")
	}
	if _, ok := s.lists[key]; ok {
		return 0, fmt.Errorf("WRONGTYPE Operation against a key holding the wrong kind of value")
	}
	if _, ok := s.streams[key]; ok {
		return 0, fmt.Errorf("WRONGTYPE Operation against a key holding the wrong kind of value")
	}

	zs, ok := s.zsets[key]
	if !ok {
		zs = NewZSet()
		s.zsets[key] = zs
	}

	var added int64
	if _, exists := zs.dict[member]; !exists {
		added = 1
		zs.items = append(zs.items, zsetEntry{member: member, score: score})
	} else {
		for i := range zs.items {
			if zs.items[i].member == member {
				zs.items[i].score = score
				break
			}
		}
	}

	zs.dict[member] = score
	slices.SortFunc(zs.items, func(a, b zsetEntry) int {
		if a.score < b.score {
			return -1
		}
		if a.score > b.score {
			return 1
		}
		return strings.Compare(a.member, b.member)
	})

	s.currentKeyVersion[key]++
	return added, nil
}

func (s *Store) ZRank(zSetKey string, member string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	zs, ok := s.zsets[zSetKey]
	if !ok {
		return -1
	}

	var rank int64
	if _, exists := zs.dict[member]; !exists {
		return -1
	} else {
		for i := range zs.items {
			if zs.items[i].member == member {
				rank = int64(i)
				break
			}
		}
	}
	return rank
}

func (s *Store) ZRange(zSetKey string, startIdx int, endIdx int) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var resp []string
	zs, ok := s.zsets[zSetKey]
	if !ok {
		return resp
	}
	totalMembers := len(zs.items)
	if totalMembers == 0 {
		return resp
	}
	if startIdx < 0 {
		startIdx += totalMembers
		if startIdx < 0 {
			startIdx = 0
		}
	}
	if endIdx < 0 {
		endIdx += totalMembers
		if endIdx < 0 {
			endIdx = 0
		}
	}
	if endIdx >= totalMembers {
		endIdx = totalMembers - 1
	}
	if startIdx >= totalMembers || startIdx > endIdx {
		return resp
	}

	for index := range zs.items {
		if index >= startIdx && index <= endIdx {
			resp = append(resp, zs.items[index].member)
		}
	}
	return resp
}

func (s *Store) ZCard(zSetKey string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	zs, ok := s.zsets[zSetKey]
	if !ok {
		return 0
	}
	return int64(len(zs.items))
}

func (s *Store) ZScore(zSetKey string, member string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	zs, ok := s.zsets[zSetKey]
	if !ok {
		return ""
	}
	score, exists := zs.dict[member]
	if !exists {
		return ""
	}
	
	resp := strconv.FormatFloat(score, 'g', -1, 64)
	return resp
}

func (s *Store) ZRem(zSetKey string, member string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	zs, ok := s.zsets[zSetKey]
	if !ok {
		return 0
	}
	_, exists := zs.dict[member]
	if !exists {
		return 0
	}
	delete(zs.dict, member)
	var newItems []zsetEntry
	for i := range zs.items {
		if zs.items[i].member == member {
			continue
		} else {
			var newZSetEntry zsetEntry
			newZSetEntry.member = zs.items[i].member
			newZSetEntry.score = zs.items[i].score
			newItems = append(newItems, newZSetEntry)
		}
	}
	zs.items = newItems
	if len(zs.items) == 0{
		delete(s.zsets, zSetKey)
	}
	return 1
}