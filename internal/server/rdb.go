package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func ResolvePath(dir string, dbfilename string) ([]byte, error) {
	filePath := filepath.Join(dir, dbfilename)
	data, err := os.ReadFile(filePath)
	if err != nil {
		errMsg := fmt.Sprintf("Error Reading File from the filePath:%s, err:%s", filePath, err)
		return []byte{}, errors.New(errMsg)
	}
	return data, nil
}

func readEncodedLength(data []byte, pos int) (length int, isEncodedInt bool, intType byte, nextPos int, ok bool) {
	if pos >= len(data) {
		return 0, false, 0, pos, false
	}

	b := data[pos]
	pos++
	kind := b >> 6

	switch kind {
	case 0:
		return int(b & 0x3F), false, 0, pos, true
	case 1:
		if pos >= len(data) {
			return 0, false, 0, pos, false
		}
		length = (int(b&0x3F) << 8) | int(data[pos])
		pos++
		return length, false, 0, pos, true
	case 2:
		if pos+4 > len(data) {
			return 0, false, 0, pos, false
		}
		length = int(binary.BigEndian.Uint32(data[pos : pos+4]))
		pos += 4
		return length, false, 0, pos, true
	case 3:
		return 0, true, b, pos, true
	default:
		return 0, false, 0, pos, false
	}
}

func readEncodedString(data []byte, pos int) (val string, nextPos int, ok bool) {
	length, isEncodedInt, intType, pos, ok := readEncodedLength(data, pos)
	if !ok {
		return "", pos, false
	}

	if isEncodedInt {
		switch intType {
		case 0xC0:
			if pos+1 > len(data) {
				return "", pos, false
			}
			v := int64(int8(data[pos]))
			return strconv.FormatInt(v, 10), pos + 1, true
		case 0xC1:
			if pos+2 > len(data) {
				return "", pos, false
			}
			v := int64(int16(binary.LittleEndian.Uint16(data[pos : pos+2])))
			return strconv.FormatInt(v, 10), pos + 2, true
		case 0xC2:
			if pos+4 > len(data) {
				return "", pos, false
			}
			v := int64(int32(binary.LittleEndian.Uint32(data[pos : pos+4])))
			return strconv.FormatInt(v, 10), pos + 4, true
		default:
			return "", pos, false
		}
	}

	if length < 0 || pos+length > len(data) {
		return "", pos, false
	}

	val = string(data[pos : pos+length])
	return val, pos + length, true
}

func ReadRdbFileData(data []byte, handler *Handler) {
	if len(data) < 9 || handler == nil || handler.store == nil {
		return
	}
	if string(data[0:9]) != constant.REDIS0011 {
		fmt.Fprintf(os.Stderr, "RDB header mismatch: got=%q want=%q\n", string(data[0:9]), constant.REDIS0011)
		return
	}

	pos := 9
	var expiresAtMs int64 = -1

	for pos < len(data) {
		opcode := data[pos]
		pos++
		fmt.Fprintf(os.Stderr, "RDB op=0x%02X pos=%d\n", opcode, pos-1)
		switch opcode {
		case 0xFF:
			return
		case 0xFA:
			_, nextPos, ok1 := readEncodedString(data, pos)
			if !ok1 {
				return
			}
			_, nextPos, ok2 := readEncodedString(data, nextPos)
			if !ok2 {
				return
			}
			pos = nextPos
		case 0xFE:
			_, _, _, nextPos, ok := readEncodedLength(data, pos)
			if !ok {
				return
			}
			pos = nextPos
		case 0xFB:
			_, _, _, nextPos, ok1 := readEncodedLength(data, pos)
			if !ok1 {
				return
			}
			_, _, _, nextPos, ok2 := readEncodedLength(data, nextPos)
			if !ok2 {
				return
			}
			pos = nextPos
		case 0xFC:
			if pos+8 > len(data) {
				return
			}
			expiresAtMs = int64(binary.LittleEndian.Uint64(data[pos : pos+8]))
			pos += 8
		case 0xFD:
			if pos+4 > len(data) {
				return
			}
			sec := binary.LittleEndian.Uint32(data[pos : pos+4])
			expiresAtMs = int64(sec) * 1000
			pos += 4
		case 0x00:
			key, nextPos, okKey := readEncodedString(data, pos)
			if !okKey {
				return
			}
			val, nextPos, okVal := readEncodedString(data, nextPos)
			if !okVal {
				return
			}
			pos = nextPos
			fmt.Fprintf(os.Stderr, "RDB set key=%q val=%q exp=%d\n", key, val, expiresAtMs)
			if expiresAtMs >= 0 {
				remaining := time.Until(time.UnixMilli(expiresAtMs))
				if remaining > 0 {
					handler.store.Set(key, val, remaining)
				}
				expiresAtMs = -1
			} else {
				handler.store.Set(key, val, 0)
			}
		default:
			fmt.Fprintf(os.Stderr, "RDB default exit op=0x%02X pos=%d\n", opcode, pos-1)
			return
		}
	}
}
