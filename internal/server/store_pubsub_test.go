package server

import (
	"bytes"
	"net"
	"sync"
	"testing"
	"time"
)

func newTestPubSubHandler() *Handler {
	ps := NewPubSubEntry()
	return &Handler{
		store:  NewStore(),
		pubSub: ps,
	}
}

func TestPubSubSubscribePublishUnsubscribeAndCleanup(t *testing.T) {
	h := newTestPubSubHandler()
	tx := NewTxSession()

	c1, peer1 := net.Pipe()
	defer c1.Close()
	defer peer1.Close()

	var peerBuf bytes.Buffer
	var peerMu sync.Mutex
	doneRead := make(chan struct{})
	go func() {
		defer close(doneRead)
		tmp := make([]byte, 512)
		for {
			_ = peer1.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
			n, err := peer1.Read(tmp)
			if n > 0 {
				peerMu.Lock()
				peerBuf.Write(tmp[:n])
				peerMu.Unlock()
			}
			if err != nil {
				return
			}
		}
	}()

	subResps := h.Subscribe(c1, tx, []string{"news", "alerts"})
	if len(subResps) != 2 || !tx.inSubscribedMode {
		t.Fatalf("expected 2 subscribe responses and subscribed mode, got len=%d mode=%v", len(subResps), tx.inSubscribedMode)
	}

	delivered := h.Publish([]string{"news", "hello"})
	if delivered != 1 {
		t.Fatalf("expected 1 delivery, got %d", delivered)
	}

	unsubResps := h.Unsubscribe(c1, tx, []string{"news"})
	if len(unsubResps) != 1 || !tx.inSubscribedMode {
		t.Fatalf("expected still subscribed to alerts, got %+v mode=%v", unsubResps, tx.inSubscribedMode)
	}

	h.CleanupSubscriptions(c1, tx)
	if tx.inSubscribedMode || len(tx.subscribedChans) != 0 {
		t.Fatalf("expected cleanup to clear subscription state")
	}

	_ = peer1.Close()
	<-doneRead

	peerMu.Lock()
	raw := peerBuf.String()
	peerMu.Unlock()
	if len(raw) == 0 {
		t.Fatalf("expected published RESP payload on peer connection")
	}
}

func TestPubSubPublishPrunesClosedConnAndRace(t *testing.T) {
	h := newTestPubSubHandler()
	tx := NewTxSession()

	c1, peer1 := net.Pipe()
	_ = peer1.Close()
	_ = c1.Close()

	_ = h.Subscribe(c1, tx, []string{"ephemeral"})
	if delivered := h.Publish([]string{"ephemeral", "ping"}); delivered != 0 {
		t.Fatalf("expected 0 deliveries for closed conn, got %d", delivered)
	}

	h.pubSub.mu.Lock()
	_, stillPresent := h.pubSub.SubscribedChans["ephemeral"]
	h.pubSub.mu.Unlock()
	if stillPresent {
		t.Fatalf("expected closed conn pruned from SubscribedChans")
	}

	const workers = 8
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			conn, peer := net.Pipe()
			defer conn.Close()
			defer peer.Close()
			go func() {
				buf := make([]byte, 256)
				for {
					_ = peer.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
					if _, err := peer.Read(buf); err != nil {
						return
					}
				}
			}()
			sess := NewTxSession()
			_ = h.Subscribe(conn, sess, []string{"ch"})
			_ = h.Publish([]string{"ch", "msg"})
			_ = h.Unsubscribe(conn, sess, []string{"ch"})
			h.CleanupSubscriptions(conn, sess)
			_ = id
		}(w)
	}
	wg.Wait()
}
