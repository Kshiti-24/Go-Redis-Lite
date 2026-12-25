package server

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
	types "github.com/kshiti-24/go-redis-lite/internal/protocol"
)

func StartReplicationHandshake(flags FlagEntry) (net.Conn, []byte, error) {
	parts := strings.Fields(flags.Replicaof)
	if len(parts) != 2 {
		return nil, []byte{}, fmt.Errorf("invalid replicaof %q", flags.Replicaof)
	}

	addr := net.JoinHostPort(parts[0], parts[1])
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, []byte{}, fmt.Errorf("connect to master %s: %w", addr, err)
	}

	var rem []byte

	fmt.Printf("[replica:%d] handshake -> PING\n", flags.Port)

	if err := sendRESPCommand(conn, "PING"); err != nil {
		_ = conn.Close()
		return nil, rem, err
	}
	if err := expectMasterSimpleString(conn, &rem, "PONG"); err != nil {
		_ = conn.Close()
		return nil, rem, fmt.Errorf("PING handshake: %w", err)
	}

	fmt.Printf("[replica:%d] handshake -> REPLCONF listening-port %d\n", flags.Port, flags.Port)

	if err := sendRESPCommand(conn, "REPLCONF", "listening-port", strconv.Itoa(flags.Port)); err != nil {
		_ = conn.Close()
		return nil, rem, err
	}
	if err := expectMasterSimpleString(conn, &rem, "OK"); err != nil {
		_ = conn.Close()
		return nil, rem, fmt.Errorf("REPLCONF listening-port: %w", err)
	}

	fmt.Printf("[replica:%d] handshake -> REPLCONF capa psync2\n", flags.Port)

	if err := sendRESPCommand(conn, "REPLCONF", "capa", "psync2"); err != nil {
		_ = conn.Close()
		return nil, rem, err
	}
	if err := expectMasterSimpleString(conn, &rem, "OK"); err != nil {
		_ = conn.Close()
		return nil, rem, fmt.Errorf("REPLCONF capa: %w", err)
	}

	fmt.Printf("[replica:%d] handshake -> PSYNC ? -1\n", flags.Port)

	if err := sendRESPCommand(conn, "PSYNC", "?", "-1"); err != nil {
		_ = conn.Close()
		return nil, rem, err
	}
	resyncVal, err := readMasterReply(conn, &rem)
	if err != nil {
		_ = conn.Close()
		return nil, rem, fmt.Errorf("PSYNC FULLRESYNC: %w", err)
	}
	if resyncVal.Type == constant.ErrorType {
		_ = conn.Close()
		return nil, rem, fmt.Errorf("PSYNC master error: %s", resyncVal.Str)
	}
	if resyncVal.Type != constant.SimpleStringType || !strings.HasPrefix(strings.ToUpper(resyncVal.Str), "FULLRESYNC") {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("unexpected PSYNC reply: type=%q str=%q", resyncVal.Type, resyncVal.Str)
	}
	if err := readRDBSnapshot(conn, &rem); err != nil {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("RDB snapshot: %w", err)
	}

	return conn, rem, nil
}

func readRDBSnapshot(conn net.Conn, rem *[]byte) error {
	tmp := make([]byte, 4096)
	var headerEnd int
	for {
		if len(*rem) > 0 && (*rem)[0] != '$' {
			return fmt.Errorf("expected '$' RDB header, got %q", (*rem)[0])
		}
		if idx := bytes.Index(*rem, constant.CRLFBytes); idx != -1 {
			headerEnd = idx + 2
			break
		}
		n, err := conn.Read(tmp)
		if n > 0 {
			*rem = append(*rem, tmp[:n]...)
		}
		if err != nil && (!errors.Is(err, io.EOF) || n == 0) {
			return err
		}
	}

	rdbLen, err := strconv.Atoi(string((*rem)[1 : headerEnd-2]))
	if err != nil || rdbLen < 0 {
		return fmt.Errorf("invalid RDB length %q", string((*rem)[1:headerEnd-2]))
	}

	totalNeeded := headerEnd + rdbLen
	for len(*rem) < totalNeeded {
		n, err := conn.Read(tmp)
		if n > 0 {
			*rem = append(*rem, tmp[:n]...)
		}
		if err != nil && (!errors.Is(err, io.EOF) || n == 0) {
			return err
		}
	}

	*rem = (*rem)[totalNeeded:]
	return nil
}

func sendRESPCommand(conn net.Conn, args ...string) error {
	elems := make([]types.RESPValue, len(args))
	for i, arg := range args {
		elems[i] = types.RESPValue{Type: constant.BulkStringType, Str: arg}
	}
	return WriteRESP(conn, types.RESPValue{
		Type:  constant.ArrayType,
		Array: elems,
	})
}

func expectMasterSimpleString(conn net.Conn, rem *[]byte, expect string) error {
	val, err := readMasterReply(conn, rem)
	if err != nil {
		return err
	}
	if val.Type == constant.ErrorType {
		return fmt.Errorf("master error: %s", val.Str)
	}
	if val.Type != constant.SimpleStringType || !strings.EqualFold(val.Str, expect) {
		return fmt.Errorf("expected +%s, got type=%q str=%q", expect, val.Type, val.Str)
	}
	return nil
}

func readMasterReply(conn net.Conn, rem *[]byte) (types.RESPValue, error) {
	tmp := make([]byte, 4096)
	for {
		val, end, err := ParseRESP(*rem, 0)
		if err == nil {
			*rem = (*rem)[end:]
			if len(*rem) == 0 {
				*rem = (*rem)[:0]
			}
			return val, nil
		}
		if !errors.Is(err, constant.ErrIncomplete) {
			return types.RESPValue{}, err
		}

		n, readErr := conn.Read(tmp)
		if n > 0 {
			*rem = append(*rem, tmp[:n]...)
		}
		if readErr != nil {
			if n > 0 && errors.Is(readErr, io.EOF) {
				continue
			}
			return types.RESPValue{}, readErr
		}
	}
}