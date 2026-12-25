package server

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

const masterReplID = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
const emptyRDBHex = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2"

func replicationInfo(flags FlagEntry) string {
	if flags.Replicaof != "" {
		return "role:slave"
	}

	lines := []string{
		"role:master",
		"master_replid:" + masterReplID,
		"master_repl_offset:0",
	}

	return strings.Join(lines, constant.CRLFString)
}

func (h *Handler) isReplicaConn(conn net.Conn) bool {
	if conn == nil {
		return false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.replicaConns[conn]
}

func emptyRDBBytes() ([]byte, error) {
	return hex.DecodeString(strings.Map(func(r rune) rune {
		if r == ' ' || r == '\n' || r == '\r' || r == '\t' {
			return -1
		}
		return r
	}, emptyRDBHex))
}

func writeFullResync(w io.Writer) error {
	rdb, err := emptyRDBBytes()
	if err != nil {
		return err
	}
	if len(rdb) == 0 { 
		return errors.New("empty RDB payload") 
	}

	header := fmt.Sprintf("+FULLRESYNC %s 0\r\n", masterReplID)
	if _, err := io.WriteString(w, header); err != nil {
		return err
	}

	prefix := "$" + strconv.Itoa(len(rdb)) + "\r\n"
	if _, err := io.WriteString(w, prefix); err != nil {
		return err
	}

	_, err = w.Write(rdb)
	return err
}

func (h *Handler) addConnToReplicas(conn net.Conn) {
	if conn == nil {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if h.replicaConns == nil {
		h.replicaConns = make(map[net.Conn]bool)
	}
	h.replicaConns[conn] = true
	delete(h.replicaAcks, conn)

	for _, existing := range h.replicas {
		if existing == conn {
			return
		}
	}
	h.replicas = append(h.replicas, conn)
}

func (h *Handler) sendCommandToReplicas(cmd string, args []string) {
	payload := []byte(makeReplicaData(cmd, args))

	h.mu.Lock()
	defer h.mu.Unlock()

	fmt.Printf("[master] send -> %s %v (replicas=%d)\n", cmd, args, len(h.replicas))

	n := 0
	for _, conn := range h.replicas {
		if conn == nil {
			continue
		}
		_ = conn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
		written, err := conn.Write(payload)
		_ = conn.SetWriteDeadline(time.Time{})
		if err != nil || written < len(payload) {
			fmt.Printf("[master] drop replica after write err=%v\n", err)
			_ = conn.Close()
			delete(h.replicaAcks, conn)
			delete(h.replicaConns, conn)
			continue
		}
		h.replicas[n] = conn
		n++
	}

	clear(h.replicas[n:])
	h.replicas = h.replicas[:n]

	if n > 0 {
		h.masterOffset += len(payload)
		h.hasPendingWrites = true
	}
}

func makeReplicaData(cmd string, args []string) string {
	var b strings.Builder
	b.WriteByte('*')
	b.WriteString(strconv.Itoa(len(args) + 1))
	b.WriteString(constant.CRLFString)

	writeBulk(&b, cmd)
	for _, arg := range args {
		writeBulk(&b, arg)
	}
	return b.String()
}

func writeBulk(b *strings.Builder, s string) {
	b.WriteByte('$')
	b.WriteString(strconv.Itoa(len(s)))
	b.WriteString(constant.CRLFString)
	b.WriteString(s)
	b.WriteString(constant.CRLFString)
}

func (h *Handler) clearPendingWriteStatus(replicas []net.Conn, targetOffset int) {
	if len(replicas) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.masterOffset != targetOffset {
		return
	}
	for _, conn := range replicas {
		if h.replicaAcks[conn] < targetOffset {
			return
		}
	}
	h.hasPendingWrites = false
}

func (h *Handler) recordReplicaAck(conn net.Conn, offset int) {
	if conn == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.replicaAcks == nil {
		h.replicaAcks = make(map[net.Conn]int)
	}
	if offset > h.replicaAcks[conn] {
		h.replicaAcks[conn] = offset
	}
}

func (h *Handler) countAckedReplicas(replicas []net.Conn, targetOffset int) int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	acked := 0
	for _, conn := range replicas {
		if h.replicaAcks[conn] >= targetOffset {
			acked++
		}
	}
	return acked
}