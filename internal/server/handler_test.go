package server

import (
	"bytes"
	"net"
	"strings"
	"testing"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
	types "github.com/kshiti-24/go-redis-lite/internal/protocol"
)

type discardConn struct {
	buf bytes.Buffer
}

func (c *discardConn) Read([]byte) (int, error)         { return 0, net.ErrClosed }
func (c *discardConn) Write(p []byte) (int, error)      { return c.buf.Write(p) }
func (c *discardConn) Close() error                     { return nil }
func (c *discardConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *discardConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *discardConn) SetDeadline(time.Time) error      { return nil }
func (c *discardConn) SetReadDeadline(time.Time) error  { return nil }
func (c *discardConn) SetWriteDeadline(time.Time) error { return nil }

func newTestHandler() *Handler {
	h := NewHandler(NewStore())
	h.replicaConns = make(map[net.Conn]bool)
	h.replicaAcks = make(map[net.Conn]int)
	return h
}

func TestHandlerAuthGateAndSubscribedMode(t *testing.T) {
	h := newTestHandler()
	if err := h.store.SetUser(constant.Default, []string{">secret"}); err != nil {
		t.Fatalf("SetUser failed: %v", err)
	}

	conn := &discardConn{}
	tx := NewTxSession()
	h.InitSessionAuth(tx, false)
	if tx.isAuthenticated {
		t.Fatalf("expected session to require AUTH when default user has password")
	}

	// Unauthenticated SET must be rejected.
	h.DispatchCommand(conn, tx, []string{"SET", "k", "v"}, FlagEntry{}, false)
	if !strings.Contains(conn.buf.String(), "NOAUTH") {
		t.Fatalf("expected NOAUTH response, got %q", conn.buf.String())
	}

	// AUTH succeeds and unlocks commands.
	conn.buf.Reset()
	h.DispatchCommand(conn, tx, []string{"AUTH", "default", "secret"}, FlagEntry{}, false)
	if !tx.isAuthenticated {
		t.Fatalf("expected session to be authenticated after AUTH")
	}

	// Subscribed mode blocks disallowed commands like SET, allows PING.
	tx.inSubscribedMode = true
	conn.buf.Reset()
	h.DispatchCommand(conn, tx, []string{"SET", "k", "v"}, FlagEntry{}, false)
	if !strings.Contains(conn.buf.String(), "only (P|S)SUBSCRIBE") {
		t.Fatalf("expected subscribed-mode error, got %q", conn.buf.String())
	}

	pingResp := h.handlePing(nil, tx)
	if pingResp.Type != constant.ArrayType || len(pingResp.Array) != 2 || pingResp.Array[0].Str != "pong" {
		t.Fatalf("unexpected subscribed PING response: %+v", pingResp)
	}
}

func TestHandlerTransactionsWatchAndAOFGating(t *testing.T) {
	h := newTestHandler()
	conn := &discardConn{}
	tx := NewTxSession()
	h.InitSessionAuth(tx, false)

	// WATCH + MULTI + QUEUED + EXEC.
	if resp := h.handleWatch(tx, []string{"counter"}); resp.Str != "OK" {
		t.Fatalf("WATCH failed: %+v", resp)
	}
	if resp := h.handleMulti(tx); resp.Str != "OK" {
		t.Fatalf("MULTI failed: %+v", resp)
	}
	h.DispatchCommand(conn, tx, []string{"INCR", "counter"}, FlagEntry{}, false)
	if !strings.Contains(conn.buf.String(), "QUEUED") {
		t.Fatalf("expected QUEUED, got %q", conn.buf.String())
	}

	execResp := h.handleExec(tx, FlagEntry{}, false)
	if execResp.Type != constant.ArrayType || len(execResp.Array) != 1 || execResp.Array[0].Int != 1 {
		t.Fatalf("unexpected EXEC result: %+v", execResp)
	}

	// Mutating watched key outside tx invalidates next EXEC (nil array).
	if resp := h.handleWatch(tx, []string{"counter"}); resp.Str != "OK" {
		t.Fatalf("WATCH failed: %+v", resp)
	}
	_ = h.handleMulti(tx)
	h.store.Set("counter", "99", 0)
	abortResp := h.handleExec(tx, FlagEntry{}, false)
	if !abortResp.IsNull {
		t.Fatalf("expected aborted EXEC (IsNull=true), got %+v", abortResp)
	}

	// shouldAppendAOF skips errors and null BLPOP.
	if shouldAppendAOF(constant.SET, types.RESPValue{Type: constant.ErrorType}) {
		t.Fatalf("expected error response not to append to AOF")
	}
	if shouldAppendAOF(constant.BLPOP, types.RESPValue{Type: constant.ArrayType, IsNull: true}) {
		t.Fatalf("expected timed-out BLPOP not to append to AOF")
	}
	if !shouldAppendAOF(constant.SET, types.RESPValue{Type: constant.SimpleStringType, Str: "OK"}) {
		t.Fatalf("expected successful SET to append to AOF")
	}
}

func TestHandlerGeoACLAndCommandValidation(t *testing.T) {
	h := newTestHandler()

	// GEOADD + GEOPOS + GEODIST + GEOSEARCH.
	if resp := h.handleGeoadd([]string{"cities", "80.9462", "26.8467", "Lucknow"}, true); resp.Int != 1 {
		t.Fatalf("expected GEOADD=1, got %+v", resp)
	}
	if resp := h.handleGeoadd([]string{"cities", "77.2090", "28.6139", "Delhi"}, true); resp.Int != 1 {
		t.Fatalf("expected GEOADD=1, got %+v", resp)
	}
	posResp := h.handleGeopos([]string{"cities", "Lucknow", "Missing"})
	if len(posResp.Array) != 2 || len(posResp.Array[0].Array) != 2 || !posResp.Array[1].IsNull {
		t.Fatalf("unexpected GEOPOS response: %+v", posResp)
	}
	distResp := h.handleGeodist([]string{"cities", "Lucknow", "Delhi"})
	if distResp.Type != constant.BulkStringType || distResp.IsNull {
		t.Fatalf("unexpected GEODIST response: %+v", distResp)
	}
	searchResp := h.handleGeosearch([]string{"cities", "FROMLONLAT", "80.9462", "26.8467", "BYRADIUS", "50", "km"})
	if len(searchResp.Array) != 1 || searchResp.Array[0].Str != "Lucknow" {
		t.Fatalf("unexpected GEOSEARCH response: %+v", searchResp)
	}
	if bad := h.handleGeosearch([]string{"cities", "FROMLONLAT", "80.9", "26.8", "BYRADIUS", "5", "parsecs"}); bad.Type != constant.ErrorType {
		t.Fatalf("expected unit error, got %+v", bad)
	}

	// ACL WHOAMI / GETUSER / SETUSER.
	tx := NewTxSession()
	h.InitSessionAuth(tx, false)
	who := h.handleAcl([]string{"WHOAMI"}, tx)
	if who.Str != constant.Default {
		t.Fatalf("expected default user, got %+v", who)
	}
	if okResp := h.handleAcl([]string{"SETUSER", constant.Default, ">pw123"}, tx); okResp.Str != "OK" {
		t.Fatalf("SETUSER failed: %+v", okResp)
	}
	userResp := h.handleAcl([]string{"GETUSER", constant.Default}, tx)
	if len(userResp.Array) != 4 {
		t.Fatalf("unexpected GETUSER array: %+v", userResp)
	}
}
