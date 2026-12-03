package server

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"strconv"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
	types "github.com/kshiti-24/go-redis-lite/internal/protocol"
)

func (h *Handler) ProcessPending(conn net.Conn, tx *txSession, rem []byte, flags FlagEntry, isReplication bool) []byte {
	for {
		val, end, err := ParseRESP(rem, 0)
		if errors.Is(err, constant.ErrIncomplete) {
			return rem
		}
		if err != nil {
			if !isReplication {
				WriteRESP(conn, types.RESPValue{
					Type: constant.ErrorType,
					Str:  "ERR protocol error: " + err.Error(),
				})
			} else {
				fmt.Printf("[replica:%d] master stream parse error: %v\n", flags.Port, err)
			}
			return rem
		}

		rem = rem[end:]

		if args, ok := ExtractCommandArgs(val); ok {
			if isReplication {
				fmt.Printf("[replica:%d] recv <- %v\n", flags.Port, args)
			}
			h.DispatchCommand(conn, tx, args, flags, isReplication)
			if isReplication {
				h.mu.Lock()
				h.replicationOffset += end
				h.mu.Unlock()
			}
		} else if !isReplication {
			WriteRESP(conn, types.RESPValue{
				Type: constant.ErrorType,
				Str:  "ERR expected array of bulk strings",
			})
		}

		if len(rem) == 0 {
			return nil
		}
	}
}

func ParseRESP(data []byte, pos int) (types.RESPValue, int, error) {
	if pos >= len(data) {
		return types.RESPValue{}, pos, constant.ErrIncomplete
	}

	t := data[pos]
	pos++

	switch t {
	case constant.SimpleStringType:
		line, next, ok := readLine(data, pos)
		if !ok {
			return types.RESPValue{}, 0, constant.ErrIncomplete
		}
		return types.RESPValue{Type: constant.SimpleStringType, Str: string(line)}, next, nil

	case constant.ErrorType:
		line, next, ok := readLine(data, pos)
		if !ok {
			return types.RESPValue{}, 0, constant.ErrIncomplete
		}
		return types.RESPValue{Type: constant.ErrorType, Str: string(line)}, next, nil

	case constant.IntegerType:
		line, next, ok := readLine(data, pos)
		if !ok {
			return types.RESPValue{}, 0, constant.ErrIncomplete
		}
		num, err := strconv.ParseInt(string(line), 10, 64)
		if err != nil {
			return types.RESPValue{}, 0, fmt.Errorf("invalid integer %q: %w", string(line), err)
		}
		return types.RESPValue{Type: constant.IntegerType, Int: num}, next, nil

	case constant.BulkStringType:
		line, next, ok := readLine(data, pos)
		if !ok {
			return types.RESPValue{}, 0, constant.ErrIncomplete
		}
		n, err := strconv.Atoi(string(line))
		if err != nil {
			return types.RESPValue{}, 0, fmt.Errorf("invalid bulk length %q: %w", string(line), err)
		}
		if n == -1 {
			return types.RESPValue{Type: constant.BulkStringType, IsNull: true}, next, nil
		}
		if n < 0 {
			return types.RESPValue{}, 0, fmt.Errorf("negative bulk length %d", n)
		}

		end := next + n
		if end+2 > len(data) {
			return types.RESPValue{}, 0, constant.ErrIncomplete
		}
		if data[end] != '\r' || data[end+1] != '\n' {
			return types.RESPValue{}, 0, errors.New("bulk string missing trailing CRLF")
		}

		return types.RESPValue{Type: constant.BulkStringType, Str: string(data[next:end])}, end + 2, nil

	case constant.ArrayType:
		line, next, ok := readLine(data, pos)
		if !ok {
			return types.RESPValue{}, 0, constant.ErrIncomplete
		}
		n, err := strconv.Atoi(string(line))
		if err != nil {
			return types.RESPValue{}, 0, fmt.Errorf("invalid array length %q: %w", string(line), err)
		}
		if n == -1 {
			return types.RESPValue{Type: constant.ArrayType, IsNull: true}, next, nil
		}
		if n < 0 {
			return types.RESPValue{}, 0, fmt.Errorf("negative array length %d", n)
		}

		arr := make([]types.RESPValue, 0, n)
		for i := 0; i < n; i++ {
			el, after, err := ParseRESP(data, next)
			if err != nil {
				return types.RESPValue{}, 0, err
			}
			arr = append(arr, el)
			next = after
		}

		return types.RESPValue{Type: constant.ArrayType, Array: arr}, next, nil

	default:
		return types.RESPValue{}, 0, fmt.Errorf("unknown RESP type prefix %q", t)
	}
}

func readLine(data []byte, pos int) ([]byte, int, bool) {
	if pos > len(data) {
		return nil, pos, false
	}
	i := bytes.Index(data[pos:], constant.CRLFBytes)
	if i == -1 {
		return nil, pos, false
	}
	end := pos + i
	return data[pos:end], end + 2, true
}

func ExtractCommandArgs(val types.RESPValue) ([]string, bool) {
	if val.Type != constant.ArrayType || val.IsNull || len(val.Array) == 0 {
		return nil, false
	}
	args := make([]string, len(val.Array))
	for i, item := range val.Array {
		if item.Type != constant.BulkStringType || item.IsNull {
			return nil, false
		}
		args[i] = item.Str
	}
	return args, true
}

func WriteRESP(conn net.Conn, val types.RESPValue) (error){
	var b bytes.Buffer
	writeToBuffer(&b, val)
	_, err := conn.Write(b.Bytes())
	return err
}

func writeToBuffer(b *bytes.Buffer, val types.RESPValue) {
	switch val.Type {
	case constant.SimpleStringType:
		b.WriteByte('+')
		b.WriteString(val.Str)
		b.WriteString("\r\n")
	case constant.ErrorType:
		b.WriteByte('-')
		b.WriteString(val.Str)
		b.WriteString("\r\n")
	case constant.IntegerType:
		b.WriteByte(':')
		b.WriteString(strconv.FormatInt(val.Int, 10))
		b.WriteString("\r\n")
	case constant.BulkStringType:
		if val.IsNull {
			b.WriteString("$-1\r\n")
		} else {
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(len(val.Str)))
			b.WriteString("\r\n")
			b.WriteString(val.Str)
			b.WriteString("\r\n")
		}
	case constant.ArrayType:
		if val.IsNull {
			b.WriteString("*-1\r\n")
		} else {
			b.WriteByte('*')
			b.WriteString(strconv.Itoa(len(val.Array)))
			b.WriteString("\r\n")
			for _, elem := range val.Array {
				writeToBuffer(b, elem)
			}
		}
	}
}