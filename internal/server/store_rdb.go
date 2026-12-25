package server

import (
	"strings"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
	types "github.com/kshiti-24/go-redis-lite/internal/protocol"
)

func (s *Store) Keys(pattern string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	keys := make([]string, 0, len(s.data))

	for k, e := range s.data {
		if isEntryExpired(e, now) {
			delete(s.data, k)
			continue
		}
		if pattern == "*" || k == pattern {
			keys = append(keys, k)
		}
	}
	return keys
}

func (s* Store) Config(args []string, flags FlagEntry) types.RESPValue {
	var resp types.RESPValue
	if strings.ToUpper(args[1]) == constant.DIR {
		resp = types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "dir"},
				{Type: constant.BulkStringType, Str: flags.Dir},
			},
		}
	} else if strings.ToUpper(args[1]) == constant.DBFILENAME {
		resp = types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "dbfilename"},
				{Type: constant.BulkStringType, Str: flags.Dbfilename},
			},
		}
	} else if strings.ToUpper(args[1]) == constant.APPENDONLY {
		resp = types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "appendonly"},
				{Type: constant.BulkStringType, Str: flags.Appendonly},
			},
		}
	} else if strings.ToUpper(args[1]) == constant.APPENDDIRNAME {
		resp = types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "appenddirname"},
				{Type: constant.BulkStringType, Str: flags.Appenddirname},
			},
		}
	} else if strings.ToUpper(args[1]) == constant.APPENDFILENAME {
		resp = types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "appendfilename"},
				{Type: constant.BulkStringType, Str: flags.Appendfilename},
			},
		}
	} else if strings.ToUpper(args[1]) == constant.APPENDFSYNC {
		resp = types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "appendfsync"},
				{Type: constant.BulkStringType, Str: flags.Appendfsync},
			},
		}
	} else {
		resp = types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{},
		}
	}
	return resp
}