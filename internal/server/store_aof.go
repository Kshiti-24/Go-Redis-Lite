package server

import (
	"bytes"
	"fmt"
	"os"
	"strings"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
	types "github.com/kshiti-24/go-redis-lite/internal/protocol"
)

func isWriteCommand(cmd string) bool {
	switch cmd {
	case constant.SET,
		constant.RPUSH,
		constant.LPUSH,
		constant.LPOP,
		constant.BLPOP,
		constant.XADD,
		constant.ZADD,
		constant.ZREM,
		constant.SETBIT,
		constant.BITOP,
		constant.GEOADD,
		constant.INCR:
		return true
	default:
		return false
	}
}

func (h *Handler) appendAOF(flags FlagEntry, args []string) error {
	if !strings.EqualFold(flags.Appendonly, "yes") {
		return nil
	}

	elems := make([]types.RESPValue, len(args))
	for i, arg := range args {
		elems[i] = types.RESPValue{
			Type: constant.BulkStringType,
			Str:  arg,
		}
	}

	var b bytes.Buffer
	writeToBuffer(&b, types.RESPValue{
		Type:  constant.ArrayType,
		Array: elems,
	})

	h.aofMu.Lock()
	defer h.aofMu.Unlock()

	if h.aofPath == "" {
		return nil
	}

	f, err := os.OpenFile(h.aofPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b.Bytes()); err != nil {
		_ = f.Close()
		return err
	}
	if strings.EqualFold(flags.Appendfsync, "always") {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return err
		}
	}
	return f.Close()
}

func (h *Handler) ReplayAOF(filePath string, flags FlagEntry) error {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return err
	}

	tx := NewTxSession()
	rem := data
	for len(rem) > 0 {
		val, end, err := ParseRESP(rem, 0)
		if err != nil {
			return err
		}
		if end <= 0 || end > len(rem) {
			return fmt.Errorf("invalid AOF frame boundary: end=%d rem=%d", end, len(rem))
		}
		if args, ok := ExtractCommandArgs(val); ok {
			h.ExecuteCommand(tx, args, flags, true)
		}
		rem = rem[end:]
	}
	return nil
}
