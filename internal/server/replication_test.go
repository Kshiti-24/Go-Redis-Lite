package server

import (
	"bytes"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestReplicationInfoAndFullResync(t *testing.T) {
	if got := replicationInfo(FlagEntry{Replicaof: "127.0.0.1 6379"}); got != "role:slave" {
		t.Fatalf("expected role:slave, got %q", got)
	}

	masterInfo := replicationInfo(FlagEntry{})
	if !strings.Contains(masterInfo, "role:master") || !strings.Contains(masterInfo, masterReplID) {
		t.Fatalf("unexpected master info: %q", masterInfo)
	}

	rdb, err := emptyRDBBytes()
	if err != nil || len(rdb) == 0 {
		t.Fatalf("emptyRDBBytes failed: len=%d err=%v", len(rdb), err)
	}

	var buf bytes.Buffer
	if err := writeFullResync(&buf); err != nil {
		t.Fatalf("writeFullResync failed: %v", err)
	}
	out := buf.String()
	if !strings.HasPrefix(out, "+FULLRESYNC "+masterReplID+" 0\r\n$") {
		t.Fatalf("unexpected FULLRESYNC prefix: %q", out[:min(len(out), 80)])
	}
}

func TestReplicationReplicaTrackingAckAndPropagation(t *testing.T) {
	h := newTestHandler()
	if h.isReplicaConn(nil) {
		t.Fatalf("expected nil conn not to be a replica")
	}

	c1, peer1 := net.Pipe()
	defer c1.Close()
	defer peer1.Close()

	var peerBuf bytes.Buffer
	done := make(chan struct{})
	go func() {
		defer close(done)
		tmp := make([]byte, 512)
		for {
			_ = peer1.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
			n, err := peer1.Read(tmp)
			if n > 0 {
				peerBuf.Write(tmp[:n])
			}
			if err != nil {
				return
			}
		}
	}()

	h.addConnToReplicas(c1)
	h.addConnToReplicas(c1) // idempotent duplicate check
	if !h.isReplicaConn(c1) {
		t.Fatalf("expected c1 to be registered as replica")
	}

	h.mu.RLock()
	repCount := len(h.replicas)
	h.mu.RUnlock()
	if repCount != 1 {
		t.Fatalf("expected 1 replica after duplicate add, got %d", repCount)
	}

	h.sendCommandToReplicas("SET", []string{"k", "v"})

	h.mu.RLock()
	targetOffset := h.masterOffset
	pending := h.hasPendingWrites
	replicas := append([]net.Conn(nil), h.replicas...)
	h.mu.RUnlock()

	if targetOffset <= 0 || !pending {
		t.Fatalf("expected positive masterOffset and pending writes, got off=%d pending=%v", targetOffset, pending)
	}

	// Lower ACKs must not regress recorded offset.
	h.recordReplicaAck(c1, targetOffset-1)
	if h.countAckedReplicas(replicas, targetOffset) != 0 {
		t.Fatalf("expected 0 acked replicas below target offset")
	}

	h.recordReplicaAck(c1, targetOffset)
	if h.countAckedReplicas(replicas, targetOffset) != 1 {
		t.Fatalf("expected 1 acked replica at target offset")
	}

	h.clearPendingWriteStatus(replicas, targetOffset)
	h.mu.RLock()
	stillPending := h.hasPendingWrites
	h.mu.RUnlock()
	if stillPending {
		t.Fatalf("expected hasPendingWrites cleared after all replicas acked")
	}

	_ = peer1.Close()
	<-done
	if !strings.Contains(peerBuf.String(), "SET") {
		t.Fatalf("expected propagated SET command on peer, got %q", peerBuf.String())
	}
}

func TestReplicationPrunesClosedReplicaAndRace(t *testing.T) {
	h := newTestHandler()
	cClosed, peerClosed := net.Pipe()
	_ = peerClosed.Close()
	_ = cClosed.Close()

	h.addConnToReplicas(cClosed)
	h.sendCommandToReplicas("SET", []string{"x", "1"})

	if h.isReplicaConn(cClosed) {
		t.Fatalf("expected closed replica to be pruned after failed write")
	}

	const workers = 8
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			conn, peer := net.Pipe()
			defer conn.Close()
			defer peer.Close()
			go func() {
				buf := make([]byte, 256)
				for {
					_ = peer.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
					if _, err := peer.Read(buf); err != nil {
						return
					}
				}
			}()
			h.addConnToReplicas(conn)
			_ = h.isReplicaConn(conn)
			h.recordReplicaAck(conn, 10)
			h.mu.RLock()
			reps := append([]net.Conn(nil), h.replicas...)
			h.mu.RUnlock()
			_ = h.countAckedReplicas(reps, 10)
			h.sendCommandToReplicas("INCR", []string{"n"})
		}()
	}
	wg.Wait()
}
