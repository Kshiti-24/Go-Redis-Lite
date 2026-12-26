package server

import (
	"bytes"
	"net"
	"strings"
	"testing"
	"time"
)

func TestStartReplicationHandshakeValidationErrors(t *testing.T) {
	if _, _, err := StartReplicationHandshake(FlagEntry{Replicaof: "invalid"}); err == nil {
		t.Fatalf("expected error for malformed replicaof")
	}

	// Pick an ephemeral port and close immediately to force dial failure.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split host port failed: %v", err)
	}

	_, _, err = StartReplicationHandshake(FlagEntry{
		Port:      6380,
		Replicaof: host + " " + port,
	})
	if err == nil {
		t.Fatalf("expected connection error for closed master port")
	}
}

func TestReadRDBSnapshotAndLeftoverBuffer(t *testing.T) {
	client, serverConn := net.Pipe()
	defer client.Close()
	defer serverConn.Close()

	snapshot := []byte("RDBDATA")
	trailing := []byte("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")

	go func() {
		defer serverConn.Close()
		var payload bytes.Buffer
		payload.WriteString("$7\r\n")
		payload.Write(snapshot)
		payload.Write(trailing)

		raw := payload.Bytes()
		// Split across two writes to exercise incremental buffering.
		_, _ = serverConn.Write(raw[:4])
		time.Sleep(10 * time.Millisecond)
		_, _ = serverConn.Write(raw[4:])
	}()

	var rem []byte
	if err := readRDBSnapshot(client, &rem); err != nil {
		t.Fatalf("readRDBSnapshot failed: %v", err)
	}
	if string(rem) != string(trailing) {
		t.Fatalf("expected trailing bytes %q, got %q", string(trailing), string(rem))
	}
}

func TestReadRDBSnapshotInvalidHeader(t *testing.T) {
	client, serverConn := net.Pipe()
	defer client.Close()
	defer serverConn.Close()

	go func() {
		defer serverConn.Close()
		_, _ = serverConn.Write([]byte("+OK\r\n"))
	}()

	var rem []byte
	err := readRDBSnapshot(client, &rem)
	if err == nil || !strings.Contains(err.Error(), "expected '$' RDB header") {
		t.Fatalf("expected header error, got %v", err)
	}
}

func TestExpectMasterSimpleStringAndReadReply(t *testing.T) {
	client, serverConn := net.Pipe()
	defer client.Close()
	defer serverConn.Close()

	go func() {
		defer serverConn.Close()
		_, _ = serverConn.Write([]byte("+pong\r\n-ERR boom\r\n"))
	}()

	var rem []byte
	if err := expectMasterSimpleString(client, &rem, "PONG"); err != nil {
		t.Fatalf("expected PONG match, got %v", err)
	}
	err := expectMasterSimpleString(client, &rem, "OK")
	if err == nil || !strings.Contains(err.Error(), "master error: ERR boom") {
		t.Fatalf("expected master error, got %v", err)
	}
}
