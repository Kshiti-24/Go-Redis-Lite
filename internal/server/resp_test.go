package server

import (
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
	types "github.com/kshiti-24/go-redis-lite/internal/protocol"
)

func TestParseAndWriteRESPRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want types.RESPValue
	}{
		{
			name: "simple string",
			raw:  "+OK\r\n",
			want: types.RESPValue{Type: constant.SimpleStringType, Str: "OK"},
		},
		{
			name: "error",
			raw:  "-ERR bad\r\n",
			want: types.RESPValue{Type: constant.ErrorType, Str: "ERR bad"},
		},
		{
			name: "integer",
			raw:  ":42\r\n",
			want: types.RESPValue{Type: constant.IntegerType, Int: 42},
		},
		{
			name: "null bulk",
			raw:  "$-1\r\n",
			want: types.RESPValue{Type: constant.BulkStringType, IsNull: true},
		},
		{
			name: "null array",
			raw:  "*-1\r\n",
			want: types.RESPValue{Type: constant.ArrayType, IsNull: true},
		},
		{
			name: "command array",
			raw:  "*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n",
			want: types.RESPValue{
				Type: constant.ArrayType,
				Array: []types.RESPValue{
					{Type: constant.BulkStringType, Str: "SET"},
					{Type: constant.BulkStringType, Str: "foo"},
					{Type: constant.BulkStringType, Str: "bar"},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, end, err := ParseRESP([]byte(tc.raw), 0)
			if err != nil {
				t.Fatalf("ParseRESP failed: %v", err)
			}
			if end != len(tc.raw) {
				t.Fatalf("expected end=%d, got %d", len(tc.raw), end)
			}
			if got.Type != tc.want.Type || got.Str != tc.want.Str || got.Int != tc.want.Int || got.IsNull != tc.want.IsNull {
				t.Fatalf("mismatch: got %+v want %+v", got, tc.want)
			}

			conn := &discardConn{}
			if err := WriteRESP(conn, tc.want); err != nil {
				t.Fatalf("WriteRESP failed: %v", err)
			}
			if conn.buf.String() != tc.raw {
				t.Fatalf("wire mismatch: got %q want %q", conn.buf.String(), tc.raw)
			}
		})
	}
}

func TestParseRESPErrorsAndExtractArgs(t *testing.T) {
	if _, _, err := ParseRESP([]byte("*2\r\n$3\r\nSET\r\n"), 0); !errors.Is(err, constant.ErrIncomplete) {
		t.Fatalf("expected ErrIncomplete, got %v", err)
	}
	if _, _, err := ParseRESP([]byte("$3\r\nabcXX"), 0); err == nil {
		t.Fatalf("expected missing CRLF error")
	}
	if _, _, err := ParseRESP([]byte("!bad\r\n"), 0); err == nil {
		t.Fatalf("expected unknown prefix error")
	}

	val, _, err := ParseRESP([]byte("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"), 0)
	if err != nil {
		t.Fatalf("ParseRESP failed: %v", err)
	}
	args, ok := ExtractCommandArgs(val)
	if !ok || len(args) != 2 || args[0] != "GET" || args[1] != "k" {
		t.Fatalf("unexpected ExtractCommandArgs: %v ok=%v", args, ok)
	}

	if _, ok := ExtractCommandArgs(types.RESPValue{Type: constant.SimpleStringType, Str: "OK"}); ok {
		t.Fatalf("expected false for non-array RESPValue")
	}
}

func TestProcessPendingReplicationOffsetAndPartialFrame(t *testing.T) {
	h := newTestHandler()
	conn := &discardConn{}
	tx := NewTxSession()
	h.InitSessionAuth(tx, true)

	frame1 := "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n"
	frame2Partial := "*3\r\n$3\r\nSET\r\n$1\r\nb\r\n"

	rem := h.ProcessPending(conn, tx, []byte(frame1+frame2Partial), FlagEntry{Port: 6380}, true)
	if string(rem) != frame2Partial {
		t.Fatalf("expected leftover partial frame %q, got %q", frame2Partial, string(rem))
	}

	h.mu.RLock()
	off := h.replicationOffset
	h.mu.RUnlock()
	if off != len(frame1) {
		t.Fatalf("expected replicationOffset=%d, got %d", len(frame1), off)
	}

	if val, ok := h.store.Get("a"); !ok || val != "1" {
		t.Fatalf("expected replicated key a=1, got %q ok=%v", val, ok)
	}

	// Client protocol error writes error response.
	errConn := &discardConn{}
	_ = h.ProcessPending(errConn, NewTxSession(), []byte("?bogus\r\n"), FlagEntry{}, false)
	if !strings.Contains(errConn.buf.String(), "-ERR protocol error") {
		t.Fatalf("expected protocol error on client conn, got %q", errConn.buf.String())
	}
}

func TestReplicationAckOverPipe(t *testing.T) {
	h := newTestHandler()
	c, peer := net.Pipe()
	defer c.Close()
	defer peer.Close()

	go func() {
		_, _ = peer.Write([]byte("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$2\r\n42\r\n"))
		_ = peer.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		buf := make([]byte, 64)
		_, _ = peer.Read(buf)
	}()

	tx := NewTxSession()
	h.InitSessionAuth(tx, true)
	raw := make([]byte, 128)
	n, err := c.Read(raw)
	if err != nil && !errors.Is(err, net.ErrClosed) {
		// Pipe read after write
		_ = n
	}
	h.recordReplicaAck(c, 42)
	h.mu.RLock()
	got := h.replicaAcks[c]
	h.mu.RUnlock()
	if got != 42 {
		t.Fatalf("expected ack=42, got %d", got)
	}
}
