package server

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
	types "github.com/kshiti-24/go-redis-lite/internal/protocol"
)


func parseStreamID(entryID string) (streamID, error) {

	if entryID == "*" {
		return streamID{autoMs: true, autoSeq: true}, nil
	}

	if entryID == "$" {
		return streamID{}, nil
	}

	parts := strings.Split(entryID, "-")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return streamID{}, fmt.Errorf("invalid stream ID")
	}

	var finalStreamID streamID

	if parts[0] != "*" {
		ms, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil {
			return streamID{}, err
		}
		finalStreamID.ms = ms
	}

	if parts[1] != "*" {
		seq, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			return streamID{}, err
		}
		finalStreamID.seq = seq
	} else {
		finalStreamID.autoSeq = true
	}

	return finalStreamID, nil
}

func (s *Store) XAdd(key string, entryID string, data []string) (string, bool) {
	parsedID, err := parseStreamID(entryID)
	if err != nil {
		return "ERR Invalid stream ID specified as stream command argument", false
	}

	if !parsedID.autoMs && !parsedID.autoSeq && parsedID.ms == 0 && parsedID.seq == 0 {
		return "ERR The ID specified in XADD must be greater than 0-0", false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	streamList := s.streams[key]
	var lastID streamID
	hasLast := false
	if len(streamList) > 0 {
		lastID, err = parseStreamID(streamList[len(streamList)-1].entryID)
		hasLast = err == nil
	}
	msPart := time.Now().UnixMilli()
	if parsedID.autoMs {
		parsedID.ms = uint64(msPart)
	}
	if parsedID.autoSeq {
		if hasLast && lastID.ms == parsedID.ms {
			parsedID.seq = lastID.seq + 1
		} else if parsedID.ms == 0 {
			parsedID.seq = 1
		} else {
			parsedID.seq = 0
		}
	}

	if hasLast {
		if parsedID.ms < lastID.ms || (parsedID.ms == lastID.ms && parsedID.seq <= lastID.seq) {
			return "ERR The ID specified in XADD is equal or smaller than the target stream top item", false
		}
	}

	streamData := make(map[string]string, len(data)/2)
	for i := 0; i < len(data); i += 2 {
		streamData[data[i]] = data[i+1]
	}

	finalEntryID := entryID
	if parsedID.autoMs || parsedID.autoSeq {
		finalEntryID = strconv.FormatUint(parsedID.ms, 10) + "-" + strconv.FormatUint(parsedID.seq, 10)
	}

	s.streams[key] = append(streamList, streamEntry{
		entryID: finalEntryID,
		data:    streamData,
	})

	for _, waiterCh := range s.streamWaiterCh[key] {
		select {
		case waiterCh <- key:
		default:
		}
	}

	s.addOrUpdateKeyVersion(key)
	return finalEntryID, true
}

func parseRangeStreamID(entryID string, isEnd bool) (streamID, error) {

	if entryID == "-" && !isEnd {
		return streamID{}, nil
	}

	if entryID == "+" && isEnd {
		return streamID{ms: math.MaxUint64, seq: math.MaxUint64}, nil
	}

	if strings.Contains(entryID, "-") {
		parsed, err := parseStreamID(entryID)
		if err != nil || parsed.autoMs {
			return streamID{}, fmt.Errorf("invalid stream ID")
		}
		if parsed.autoSeq {
			if isEnd {
				parsed.seq = math.MaxUint64
			} else {
				parsed.seq = 0
			}
			parsed.autoSeq = false
		}
		return parsed, nil
	}

	ms, err := strconv.ParseUint(entryID, 10, 64)
	if err != nil {
		return streamID{}, err
	}

	seq := uint64(0)
	if isEnd {
		seq = math.MaxUint64
	}
	return streamID{ms: ms, seq: seq}, nil
}

func compareStreamID(a, b streamID) int {
	if a.ms < b.ms {
		return -1
	}
	if a.ms > b.ms {
		return 1
	}
	if a.seq < b.seq {
		return -1
	}
	if a.seq > b.seq {
		return 1
	}
	return 0
}

func (s *Store) XRange(key string, startEntryID string, endEntryID string) ([]types.RESPValue) {
	parsedStartID, startErr := parseRangeStreamID(startEntryID, false)
	parsedEndID, endErr := parseRangeStreamID(endEntryID, true)
	if startErr != nil || endErr != nil {
		return []types.RESPValue{}
	}
	
	s.mu.RLock()
	defer s.mu.RUnlock()

	streamList := s.streams[key]
	finalRespData := make([]types.RESPValue, 0)

	for _ ,entry := range streamList {
		entryID, err := parseStreamID(entry.entryID)
		if err != nil {
			continue
		}
		if compareStreamID(entryID, parsedStartID) >= 0 && compareStreamID(entryID, parsedEndID) <= 0 {
			respFields := make([]types.RESPValue, 0, len(entry.data)*2)
			for k, v := range entry.data {
				respFields = append(respFields,
					types.RESPValue{Type: constant.BulkStringType, Str: k},
					types.RESPValue{Type: constant.BulkStringType, Str: v},
				)
			}

			entryArray := []types.RESPValue{
				{Type: constant.BulkStringType, Str: entry.entryID},
				{Type: constant.ArrayType, Array: respFields},
			}

			finalRespData = append(finalRespData, types.RESPValue{
				Type:  constant.ArrayType,
				Array: entryArray,
			})
		}
	}

	return finalRespData
}

func (s* Store) XReadSingle(key string, entryID string) ([]types.RESPValue) {

	parsedID, err := parseStreamID(entryID)
	if err != nil { 
		return []types.RESPValue{} 
	}

	var streamListData []streamEntry
	streamList := s.streams[key]
	for _, streamData:= range streamList {
		parsedStreamEntryID, err := parseStreamID(streamData.entryID)
		if err != nil { 
			continue
		 }
		if parsedStreamEntryID.ms > parsedID.ms {
			streamListData = append(streamListData, streamData)
		} else if parsedStreamEntryID.ms == parsedID.ms {
			if parsedStreamEntryID.seq > parsedID.seq {
				streamListData = append(streamListData, streamData)
			}
		}
	}

	if len(streamListData) == 0 {
		return []types.RESPValue{}
	}

	finalRespData := make([]types.RESPValue, 0)
	entryArray := make([]types.RESPValue, 0)

	for _, streamEntry := range streamListData {
		respFields := make([]types.RESPValue, 0, len(streamEntry.data)*2)
			for k, v := range streamEntry.data {
				respFields = append(respFields,
					types.RESPValue{Type: constant.BulkStringType, Str: k},
					types.RESPValue{Type: constant.BulkStringType, Str: v},
				)
			}
		singleEntry := []types.RESPValue{
			{Type: constant.BulkStringType, Str: streamEntry.entryID},
			{Type: constant.ArrayType, Array: respFields},
		}
		entryArray = append(entryArray, types.RESPValue{
			Type: constant.ArrayType, Array: singleEntry,
		})
	}

	finalKeyEntryArray := []types.RESPValue{
		{Type: constant.BulkStringType, Str: key},
		{Type: constant.ArrayType, Array: entryArray},
	}

	finalRespData = []types.RESPValue{
		{Type:  constant.ArrayType, Array: finalKeyEntryArray},
	}

	return finalRespData
}

func (s *Store) readAllStreamsLocked(keys []string, entryIDs []string) []types.RESPValue {
	finalRespData := make([]types.RESPValue, 0)
	for index, key := range keys {
		respData := s.XReadSingle(key, entryIDs[index])
		finalRespData = append(finalRespData, respData...)
	}
	return finalRespData
}

func (s *Store) removeWaitersAndReadStreams(keys []string, entryIDs []string, ch chan string) ([]types.RESPValue, bool) {
	s.mu.Lock()
	s.removeStreamWaiterCh(keys, ch)
	data := s.readAllStreamsLocked(keys, entryIDs)
	s.mu.Unlock()
	if len(data) > 0 {
		return data, true
	}
	return []types.RESPValue{}, false
}

func (s *Store) removeStreamWaiterCh(keys []string, target chan string) {
	for _, key := range keys {
		allWaiters := s.streamWaiterCh[key]
		for i, ch := range allWaiters {
			if ch == target {
				updatedWaiters := append(allWaiters[:i], allWaiters[i+1:]...)
				if len(updatedWaiters) == 0 {
					delete(s.streamWaiterCh, key)
				} else {
					s.streamWaiterCh[key] = updatedWaiters
				}
				break
			}
		}
	}
}

func (s* Store) resolvePreviousEntryIDs(keys []string, entryIDs []string) ([]string) {
	resolveEntryIds := make([]string, len(entryIDs))
	for i := range entryIDs {
		if entryIDs[i] != "$" {
			resolveEntryIds[i] = entryIDs[i]
			continue
		}

		streamList := s.streams[keys[i]]
		if len(streamList) > 0 {
			resolveEntryIds[i] = streamList[len(streamList)-1].entryID
		} else {
			resolveEntryIds[i] = "0-0"
		}
	}
	return resolveEntryIds
}

func (s* Store) XRead(keys []string, entryIDs []string, isBlocking bool, timeoutSeconds time.Duration) ([]types.RESPValue, bool) {

	s.mu.RLock()
	resolveEntryIds := s.resolvePreviousEntryIDs(keys, entryIDs)
	finalRespData := s.readAllStreamsLocked(keys, resolveEntryIds)
	s.mu.RUnlock()
	
	if !isBlocking || len(finalRespData) > 0 {
		return finalRespData, true
	}

	s.mu.Lock()
	finalRespData = s.readAllStreamsLocked(keys, resolveEntryIds)
	if len(finalRespData) > 0 {
		s.mu.Unlock()
		return finalRespData, true
	}

	ch := make(chan string, len(keys))
	for _, key := range keys {
		s.streamWaiterCh[key] = append(s.streamWaiterCh[key], ch)
	}
	s.mu.Unlock()

	if timeoutSeconds <= 0 {
		<-ch
		return s.removeWaitersAndReadStreams(keys, resolveEntryIds, ch)
	}

	timer := time.NewTimer(timeoutSeconds)
	defer timer.Stop()

	select {
	case <-ch:
		return s.removeWaitersAndReadStreams(keys, resolveEntryIds, ch)
	case <-timer.C:
		s.mu.Lock()
		s.removeStreamWaiterCh(keys, ch)
		s.mu.Unlock()

		select {
		case <-ch:
			s.mu.RLock()
			data := s.readAllStreamsLocked(keys, resolveEntryIds)
			s.mu.RUnlock()
			if len(data) > 0 {
				return data, true
			}
		default:
		}
		return []types.RESPValue{}, false
	}
}