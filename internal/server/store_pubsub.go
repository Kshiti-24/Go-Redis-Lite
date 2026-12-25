package server

import (
	"net"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
	types "github.com/kshiti-24/go-redis-lite/internal/protocol"
)

func (h *Handler) CleanupSubscriptions(conn net.Conn, tx *txSession) {
	if tx == nil {
		return
	}

	h.pubSub.mu.Lock()
	defer h.pubSub.mu.Unlock()

	tx.inSubscribedMode = false
	for ch := range tx.subscribedChans {
		if subs, ok := h.pubSub.SubscribedChans[ch]; ok {
			delete(subs, conn)
			if len(subs) == 0 {
				delete(h.pubSub.SubscribedChans, ch)
			}
		}
	}
	clear(tx.subscribedChans)
}

func (h *Handler) Subscribe(conn net.Conn, tx *txSession, args []string) []types.RESPValue {
	h.pubSub.mu.Lock()
	defer h.pubSub.mu.Unlock()

	tx.inSubscribedMode = true
	resp := make([]types.RESPValue, 0, len(args))
	for _, channel := range args {
		subs := h.pubSub.SubscribedChans[channel]
		if subs == nil {
			subs = make(map[net.Conn]struct{})
			h.pubSub.SubscribedChans[channel] = subs
		}
		subs[conn] = struct{}{}

		tx.subscribedChans[channel] = struct{}{}
		count := len(tx.subscribedChans)

		resp = append(resp, types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "subscribe"},
				{Type: constant.BulkStringType, Str: channel},
				{Type: constant.IntegerType, Int: int64(count)},
			},
		})
	}

	return resp
}

func (h *Handler) Publish(args []string) int64 {
	channel := args[0]
	payload := args[1]

	h.pubSub.mu.Lock()
	subs := h.pubSub.SubscribedChans[channel]
	conns := make([]net.Conn, 0, len(subs))
	for conn := range subs {
		conns = append(conns, conn)
	}
	h.pubSub.mu.Unlock()

	msg := types.RESPValue{
		Type: constant.ArrayType,
		Array: []types.RESPValue{
			{Type: constant.BulkStringType, Str: "message"},
			{Type: constant.BulkStringType, Str: channel},
			{Type: constant.BulkStringType, Str: payload},
		},
	}

	var delivered int64
	var failed []net.Conn
	for _, conn := range conns {
		if err := WriteRESP(conn, msg); err != nil {
			failed = append(failed, conn)
			continue
		}
		delivered++
	}

	if len(failed) > 0 {
		h.pubSub.mu.Lock()
		if subs, ok := h.pubSub.SubscribedChans[channel]; ok {
			for _, conn := range failed {
				delete(subs, conn)
			}
			if len(subs) == 0 {
				delete(h.pubSub.SubscribedChans, channel)
			}
		}
		h.pubSub.mu.Unlock()
	}

	return delivered
}

func (h *Handler) Unsubscribe(conn net.Conn, tx *txSession, args []string) []types.RESPValue {
	h.pubSub.mu.Lock()
	defer h.pubSub.mu.Unlock()

	resps := make([]types.RESPValue, 0, len(args))
	var count int64
	if tx != nil && tx.subscribedChans != nil {
		count = int64(len(tx.subscribedChans))
	}

	for _, channel := range args {
		if subs, ok := h.pubSub.SubscribedChans[channel]; ok {
			delete(subs, conn)
			if len(subs) == 0 {
				delete(h.pubSub.SubscribedChans, channel)
			}
		}
		if tx != nil && tx.subscribedChans != nil {
			delete(tx.subscribedChans, channel)
			count = int64(len(tx.subscribedChans))
		}

		resps = append(resps, types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "unsubscribe"},
				{Type: constant.BulkStringType, Str: channel},
				{Type: constant.IntegerType, Int: count},
			},
		})
	}

	if tx != nil && count == 0 {
		tx.inSubscribedMode = false
	}

	return resps
}
