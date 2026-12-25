package server

import (
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
	types "github.com/kshiti-24/go-redis-lite/internal/protocol"
)

func (s *Store) popElement(key string) (string, bool) {
	list, exists := s.lists[key]
	if !exists || len(list) == 0 {
		return "", false
	}

	if len(list) == 1 {
		delete(s.lists, key)
	} else {
		s.lists[key] = list[1:]
	}

	s.addOrUpdateKeyVersion(key)
	return list[0], true
}

func (s *Store) popWaiterCh(key string) {
	for (len(s.waiters[key]) > 0 && len(s.lists[key]) > 0) {
		val, ok := s.popElement(key)
		if !ok {
			break
		}
		allWaiters := s.waiters[key]
		if len(allWaiters) == 1 {
			delete(s.waiters, key)
		} else {
			s.waiters[key] = allWaiters[1:]
		}
		allWaiters[0]<-val
	}
}

func (s *Store) RPush(key string, vals []string) (int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.lists[key] = append(s.lists[key], vals...)
	listLen := len(s.lists[key])

	s.popWaiterCh(key)
	s.addOrUpdateKeyVersion(key)
	return listLen
}

func (s* Store) LPush(key string, vals[]string) (int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	existing := s.lists[key]
	finalList := make([]string, len(vals)+len(existing))

	for i := range vals {
		finalList[i] = vals[len(vals)-1-i]
	}
	copy(finalList[len(vals):], existing)

	s.lists[key] = finalList
	listLen := len(finalList)

	s.popWaiterCh(key)
	s.addOrUpdateKeyVersion(key)
	return listLen
}

func (s *Store) LRange(key string, startIdx int, endIdx int) ([]types.RESPValue) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	list, exists := s.lists[key]
	if !exists || len(list) == 0 {
		return []types.RESPValue{}
	}

	n := len(list)
	if startIdx < 0 {
		startIdx = startIdx + n
	}
	if startIdx < 0 {
		startIdx = 0
	}

	if endIdx < 0 {
		endIdx = endIdx + n
	}
	if endIdx < 0 {
		endIdx = 0
	}

	if startIdx > endIdx || startIdx >= n {
		return []types.RESPValue{}
	}

	if endIdx >= n {
		endIdx = n - 1
	}
	
	rangeList := make([]types.RESPValue, endIdx - startIdx + 1)
	for i := startIdx; i <= endIdx; i++ {
		rangeList[i - startIdx] = types.RESPValue{Type: constant.BulkStringType, Str: list[i]}
	}
	return rangeList
}

func (s* Store) LLen(key string) (int) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	list, exists := s.lists[key]
	if !exists {
		return 0
	}
	return len(list)
}

func (s* Store) LPop(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.popElement(key)
}

func (s* Store) LPopCount(key string, count int) ([]types.RESPValue, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	list, exists := s.lists[key]
	if !exists || len(list) == 0 || count <= 0 {
		return []types.RESPValue{}, false
	}
	if count >= len(list) {
		count = len(list)
	}
	poppedList := make([]types.RESPValue, count)
	for i := range count {
		poppedList[i] = types.RESPValue{Type: constant.BulkStringType, Str: list[i]}
	}

	if count == len(list) {
		delete(s.lists, key)
	} else {
		s.lists[key] = list[count:]
	}
	s.addOrUpdateKeyVersion(key)
	return poppedList, true
}

func (s* Store) removeWaiterCh(key string, target chan string) {
	allWaiters := s.waiters[key]
	for i, ch := range allWaiters {
		if ch == target {
			updatedWaiters := append(allWaiters[:i], allWaiters[i+1:]...)
			if len(updatedWaiters) == 0 {
				delete(s.waiters, key)
			} else {
				s.waiters[key] = updatedWaiters
			}
			return
		}
	}
}

func (s* Store) BLPop(key string, timeout time.Duration) (string, bool) {
	s.mu.Lock()
	if val, ok := s.popElement(key); ok {
		s.mu.Unlock()
		return val, true
	}
	ch := make(chan string, 1)
	s.waiters[key] = append(s.waiters[key], ch)
	s.mu.Unlock()
	
	if timeout <= 0 {
		poppedElement := <-ch
		return poppedElement, true
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case poppedElement := <-ch:
		return poppedElement, true
	case <-timer.C:
		s.mu.Lock()
		s.removeWaiterCh(key, ch)
		select {
		case poppedElement := <-ch:
			s.mu.Unlock()
			return poppedElement, true
		default:
			s.mu.Unlock()
			return "", false
		}
	}
}