package server

import (
	"fmt"
	"math"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
	types "github.com/kshiti-24/go-redis-lite/internal/protocol"
)

type Handler struct {
	mu sync.RWMutex
	aofMu sync.Mutex
	aofPath string
	store *Store
	replicas []net.Conn
	replicaConns map[net.Conn]bool
	replicaAcks map[net.Conn]int
	replicationOffset int
	masterOffset int
	hasPendingWrites bool
	pubSub PubSubEntry
}

func NewHandler(store *Store) *Handler {
	return &Handler{
		store: store,
		pubSub: NewPubSubEntry(),
	}
}

func (h *Handler) DispatchCommand(conn net.Conn, tx *txSession, args []string, flags FlagEntry, isReplication bool) {
	if len(args) == 0 {
		return
	}

	repl := isReplication || h.isReplicaConn(conn)
	cmd := strings.ToUpper(args[0])
	
	subscribed := tx != nil && tx.inSubscribedMode

	if subscribed {
		if !isMethodAllowed(cmd) {
			resp := types.RESPValue{
				Type: constant.ErrorType,
				Str: fmt.Sprintf("ERR Can't execute '%s': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context", cmd),
			}
			_ = WriteRESP(conn, resp)
			return
		}
	}

	if h.handleReplicationHandshake(conn, cmd, args, repl) {
		return
	}
	if !repl && cmd != constant.AUTH && tx != nil && !tx.isAuthenticated {
		_ = WriteRESP(conn, types.RESPValue{
			Type: constant.ErrorType,
			Str:  "NOAUTH Authentication required.",
		})
		return
	}
	if !repl && h.enqueueTransactionCommand(conn, tx, cmd, args) {
		return
	}

	if cmd == constant.SUBSCRIBE {
		resps := h.handleSubscribe(conn, tx, args[1:])
		if !repl {
			for _, resp := range resps {
				_ = WriteRESP(conn, resp)
			}
		}
		return
	}
	if cmd == constant.UNSUBSCRIBE {
		resps := h.handleUnsubscribe(conn, tx, args[1:])
		if !repl {
			for _, resp := range resps {
				_ = WriteRESP(conn, resp)
			}
		}
		return
	}

	resp := h.handleCommand(cmd, args[1:], tx, flags, repl)
	h.writeResponseAndAOF(conn, cmd, args, flags, repl, resp)
}

func isMethodAllowed(cmd string) bool {
	allowedSubscribedModeMethods := []string{constant.SUBSCRIBE, constant.UNSUBSCRIBE, constant.PSUBSCRIBE, constant.PUNSUBSCRIBE, constant.PING, constant.QUIT}
	if slices.Index(allowedSubscribedModeMethods, cmd) != -1 {
		return true
	}
	return false
}

func (h *Handler) handleReplicationHandshake(conn net.Conn, cmd string, args []string, repl bool) bool {
	switch cmd {
	case constant.PSYNC:
		if err := writeFullResync(conn); err != nil {
			if !repl {
				_ = WriteRESP(conn, types.RESPValue{
					Type: constant.ErrorType,
					Str:  "ERR failed to send RDB snapshot",
				})
			}
			return true
		}
		h.addConnToReplicas(conn)
		return true

	case constant.REPLCONF:
		if !repl {
			return false
		}
		if len(args) == 3 && strings.EqualFold(args[1], "ACK") {
			if offset, err := strconv.Atoi(args[2]); err == nil {
				h.recordReplicaAck(conn, offset)
			}
			return true
		}
		if len(args) == 3 {
			if resp, ok := h.acknowledgeCommand(args[1:]); ok {
				_ = WriteRESP(conn, resp)
			}
		}
		return true
	}
	return false
}

func (h *Handler) enqueueTransactionCommand(conn net.Conn, tx *txSession, cmd string, args []string) bool {
	if !tx.inMulti {
		return false
	}
	switch cmd {
	case constant.EXEC, constant.DISCARD, constant.WATCH, constant.UNWATCH:
		return false
	}
	tx.queue = append(tx.queue, queueEntry{
		cmd:  cmd,
		args: args[1:],
	})
	_ = WriteRESP(conn, types.RESPValue{Type: constant.SimpleStringType, Str: "QUEUED"})
	return true
}

func (h *Handler) writeResponseAndAOF(conn net.Conn, cmd string, args []string, flags FlagEntry, repl bool, resp types.RESPValue) {
	if !repl && shouldAppendAOF(cmd, resp) {
		if err := h.appendAOF(flags, args); err != nil {
			fmt.Fprintf(os.Stderr, "AOF append error: %v\n", err)
		}
	}
	if !repl {
		_ = WriteRESP(conn, resp)
	}
}

func shouldAppendAOF(cmd string, resp types.RESPValue) bool {
	if !isWriteCommand(cmd) || resp.Type == constant.ErrorType {
		return false
	}
	if cmd == constant.BLPOP && resp.IsNull {
		return false
	}
	return true
}

func (h *Handler) ExecuteCommand(tx *txSession, args []string, flags FlagEntry, isReplication bool) {
	if len(args) == 0 {
		return
	}
	cmd := strings.ToUpper(args[0])
	_ = h.handleCommand(cmd, args[1:], tx, flags, isReplication)
}

func (h* Handler) acknowledgeCommand(args []string) (types.RESPValue, bool){
	if len(args) < 2 {
		return types.RESPValue{}, false
	}

	h.mu.RLock()
	defer h.mu.RUnlock()

	if strings.ToUpper(args[0]) == "GETACK" && args[1] == "*" {
		resp := types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "REPLCONF"},
				{Type: constant.BulkStringType, Str: "ACK"},
				{Type: constant.BulkStringType, Str: strconv.Itoa(h.replicationOffset)},
			},
		}
		return resp, true
	}
	return types.RESPValue{}, false
}

func (h *Handler) SetAOFPath(path string) {
	h.aofMu.Lock()
	defer h.aofMu.Unlock()
	h.aofPath = path
}

func (h *Handler) InitSessionAuth(tx *txSession, isReplication bool) {
	if tx == nil {
		return
	}
	if isReplication || h.store.IsDefaultNoPass() {
		tx.isAuthenticated = true
		tx.authedUser = constant.Default
	}
}

func (h* Handler) handleCommand(cmd string, args []string, tx *txSession, flags FlagEntry, isReplication bool) (types.RESPValue){
	var resp types.RESPValue 
	switch cmd {
	case constant.PING:
		resp = h.handlePing(args, tx)
	case constant.ECHO:
		resp = h.handleEcho(args)
	case constant.SET:
		resp = h.handleSet(args, isReplication)
	case constant.GET:
		resp = h.handleGet(args)
	case constant.RPUSH:
		resp = h.handleRPush(args, isReplication)
	case constant.LPUSH:
		resp = h.handleLPush(args, isReplication)
	case constant.LRANGE:
		resp = h.handleLRange(args)
	case constant.LLEN:
		resp = h.handleLLen(args)
	case constant.LPOP:
		resp = h.handleLPop(args, isReplication)
	case constant.BLPOP:
		resp = h.handleBLPop(args, isReplication)
	case constant.TYPE:
		resp = h.handleType(args)
	case constant.XADD:
		resp = h.handleXAdd(args, isReplication)
	case constant.XRANGE:
		resp = h.handleXRange(args)
	case constant.XREAD:
		resp = h.handleXRead(args)
	case constant.INCR:
		resp = h.handleIncr(args, isReplication)
	case constant.MULTI:
		resp = h.handleMulti(tx)
	case constant.EXEC:
		resp = h.handleExec(tx, flags, isReplication)
	case constant.DISCARD:
		resp = h.handleDiscard(tx)
	case constant.WATCH:
		resp = h.handleWatch(tx, args)
	case constant.UNWATCH:
		resp = h.handleUnwatch(tx, args)
	case constant.INFO:
		resp = h.handleInfo(args, flags)
	case constant.REPLCONF:
		resp = h.handleReplConf()
	case constant.WAIT:
		resp = h.handleWait(args)
	case constant.CONFIG:
		resp = h.handleConfig(args, flags)
	case constant.KEYS:
		resp = h.handleKeys(args)
	case constant.PUBLISH:
		resp = h.handlePublish(args)
	case constant.ZADD:
		resp = h.handleZAdd(args, isReplication)
	case constant.ZRANK:
		resp = h.handleZRank(args)
	case constant.ZRANGE:
		resp = h.handleZRange(args)
	case constant.ZCARD:
		resp = h.handleZCard(args)
	case constant.ZSCORE:
		resp = h.handleZScore(args)
	case constant.ZREM:
		resp = h.handleZRem(args, isReplication)
	case constant.SETBIT:
		resp = h.handleSetbit(args, isReplication)
	case constant.GETBIT:
		resp = h.handleGetbit(args)
	case constant.STRLEN:
		resp = h.handleStrlen(args)
	case constant.BITCOUNT:
		resp = h.handleBitcount(args)
	case constant.BITOP:
		resp = h.handleBitop(args, isReplication)
	case constant.GEOADD:
		resp = h.handleGeoadd(args, isReplication)
	case constant.GEOPOS:
		resp = h.handleGeopos(args)
	case constant.GEODIST:
		resp = h.handleGeodist(args)
	case constant.GEOSEARCH:
		resp = h.handleGeosearch(args)
	case constant.ACL:
		resp = h.handleAcl(args, tx)
	case constant.AUTH:
		resp = h.handleAuth(args, tx)
	default:
		resp = types.RESPValue{
			Type: constant.ErrorType,
			Str:  fmt.Sprintf("ERR unknown command '%s'", cmd),
		}
	}
	return resp
}

func (h *Handler) handlePing(args []string, tx *txSession) (types.RESPValue){
	subscribed := tx != nil && tx.inSubscribedMode
	switch len(args) {
	case 0:
		if subscribed {
			return types.RESPValue{Type: constant.ArrayType, Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "pong"},
				{Type: constant.BulkStringType, Str: ""},
			}}
		}
		return types.RESPValue{Type: constant.SimpleStringType, Str: "PONG"}
	case 1:
		if subscribed {
			return types.RESPValue{Type: constant.ArrayType, Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "pong"},
				{Type: constant.BulkStringType, Str: args[0]},
			}}
		}
		return types.RESPValue{Type: constant.BulkStringType, Str: args[0]}
	default:
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'PING' command"}
	}
}

func (h *Handler) handleEcho(args []string) (types.RESPValue){
	if len(args) != 1 {
		return  types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'ECHO' command"}
	}
	return types.RESPValue{Type: constant.BulkStringType, Str: args[0]}
}

func (h *Handler) handleSet(args []string, isReplication bool) (types.RESPValue){
	if len(args) != 2 && len(args) != 4 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'SET' command"}
	}

	if len(args) == 2 {
		h.store.Set(args[0], args[1], 0)
		if !isReplication {
			h.sendCommandToReplicas(constant.SET, args)
		}
		return types.RESPValue{Type: constant.SimpleStringType, Str: "OK"}
	}

	option := strings.ToUpper(args[2])
	ttlVal, err := strconv.Atoi(args[3])
	if err != nil || ttlVal <= 0 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR value is not an integer or out of range"}
	}

	switch option {
	case "PX":
		h.store.Set(args[0], args[1], time.Duration(ttlVal)*time.Millisecond)
	case "EX":
		h.store.Set(args[0], args[1], time.Duration(ttlVal)*time.Second)
	default:
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR syntax error"}	
	}

	if !isReplication {
		h.sendCommandToReplicas(constant.SET, args)
	}
	return types.RESPValue{Type: constant.SimpleStringType, Str: "OK"}
}

func (h *Handler) handleGet(args []string) (types.RESPValue){
	if len(args) != 1 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'GET' command"}
	}

	val, ok := h.store.Get(args[0])
	if !ok {
		return types.RESPValue{Type: constant.BulkStringType, IsNull: true}
	}

	return types.RESPValue{Type: constant.BulkStringType, Str: val}
}

func (h* Handler) handleRPush(args[]string, isReplication bool) (types.RESPValue){
	if(len(args) < 2){
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'RPUSH' command"}
	}
	listLen := h.store.RPush(args[0], args[1:])
	if !isReplication {
		h.sendCommandToReplicas(constant.RPUSH, args)
	}
	return types.RESPValue{Type: constant.IntegerType, Int: int64(listLen)}
}

func (h* Handler) handleLPush(args[]string, isReplication bool) (types.RESPValue){
	if(len(args) < 2){
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'LPUSH' command"}
	}
	listLen := h.store.LPush(args[0], args[1:])
	if !isReplication {
		h.sendCommandToReplicas(constant.LPUSH, args)
	}
	return types.RESPValue{Type: constant.IntegerType, Int: int64(listLen)}
}

func (h* Handler) handleLRange(args[] string) (types.RESPValue){
	if len(args) != 3 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'LRANGE' command"}
	}
	startIdx, err := strconv.Atoi(args[1])
	if err != nil {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR value is not an integer or out of range"}
	}
	endIdx, err := strconv.Atoi(args[2])
	if err != nil {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR value is not an integer or out of range"}
	}
	list := h.store.LRange(args[0], startIdx, endIdx)
	return types.RESPValue{Type: constant.ArrayType, Array: list}
}

func (h* Handler) handleLLen(args[] string) (types.RESPValue){
	if len(args) != 1 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'LLEN' command"}
	}
	listLen := h.store.LLen(args[0])
	return types.RESPValue{Type: constant.IntegerType, Int: int64(listLen)}
}

func (h* Handler) handleLPop(args[] string, isReplication bool) (types.RESPValue){
	if len(args) < 1 || len(args) > 2 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'LPOP' command"}
	}
	if(len(args) == 2) {
		num, err := strconv.Atoi(args[1])
		if err != nil || num < 0{
			return types.RESPValue{Type: constant.ErrorType, Str: "ERR value is not an integer or out of range"}
		}
		val, ok := h.store.LPopCount(args[0], num)
		if !ok {
			return types.RESPValue{Type: constant.ArrayType, IsNull: true}
		}
		if !isReplication {
			h.sendCommandToReplicas(constant.LPOP, args)
		}
		return types.RESPValue{Type: constant.ArrayType, Array: val}
	}
	val, ok := h.store.LPop(args[0])
	if !ok {
		return types.RESPValue{Type: constant.BulkStringType, IsNull: true}
	}
	if !isReplication {
		h.sendCommandToReplicas(constant.LPOP, args)
	}
	return types.RESPValue{Type: constant.BulkStringType, Str: val}
}

func (h* Handler) handleBLPop(args[] string, isReplication bool) (types.RESPValue){
	if len(args) != 2{
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'BLPOP' command"}
	}
	timeoutSeconds, err := strconv.ParseFloat(args[1], 64)
	if err != nil {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR value is not an float or out of range"}
	}
	val, ok := h.store.BLPop(args[0], time.Duration(timeoutSeconds * float64(time.Second)))
	if !ok {
		return types.RESPValue{Type: constant.ArrayType, IsNull: true}
	}

	respArr := []types.RESPValue{
			{Type: constant.BulkStringType, Str: args[0]},
			{Type: constant.BulkStringType, Str: val},
		}
	if !isReplication {
		h.sendCommandToReplicas(constant.BLPOP, args)
	}
	return types.RESPValue{Type: constant.ArrayType, Array: respArr}
}

func (h* Handler) handleType(args[] string) (types.RESPValue){
	if len(args) != 1 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'TYPE' command"}
	}

	valType := h.store.Type(args[0])
	return types.RESPValue{Type: constant.SimpleStringType, Str: valType}
}

func (h* Handler) handleXAdd(args[] string, isReplication bool) (types.RESPValue){
	if len(args) % 2 != 0 || len(args) <= 2 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'XADD' command"}
	}

	resp, ok := h.store.XAdd(args[0], args[1], args[2:])
	if !ok {
		return types.RESPValue{Type: constant.ErrorType, Str: resp}
	}
	if !isReplication {
		h.sendCommandToReplicas(constant.XADD, args)
	}
	return types.RESPValue{Type: constant.BulkStringType, Str: resp}
}

func (h* Handler) handleXRange(args[] string) (types.RESPValue){
	if len(args) != 3 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'XRANGE' command"}
	}
	list := h.store.XRange(args[0], args[1], args[2])
	return types.RESPValue{Type: constant.ArrayType, Array: list}
}

func (h* Handler) handleXRead(args[] string) (types.RESPValue){
	if len(args) > 0 && strings.EqualFold(args[0], "BLOCK") {
		if len(args) < 5 || (len(args[3:])) % 2 != 0 || !strings.EqualFold(args[2], "STREAMS"){
			return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'XREAD' command"}
		}
		keysLen := (len(args[3:])) / 2
		timeoutSeconds, err := strconv.ParseFloat(args[1], 64)
		if err != nil || timeoutSeconds < 0 {
			return types.RESPValue{Type: constant.ErrorType, Str: "ERR value is not an float or out of range"}
		}
		list, ok := h.store.XRead(args[3:keysLen+3], args[keysLen+3:], true, time.Duration(timeoutSeconds * float64(time.Millisecond))) 
		if !ok {
			return types.RESPValue{Type: constant.ArrayType, IsNull: true}
		}
		return types.RESPValue{Type: constant.ArrayType, Array: list}
	}
	
	if len(args) < 3 || (len(args[1:])) % 2 != 0 || !strings.EqualFold(args[0], "STREAMS") {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'XREAD' command"}
	}
	keysLen := (len(args[1:])) / 2
	list, ok := h.store.XRead(args[1:keysLen+1], args[keysLen+1:], false, 0)
	if !ok {
		return types.RESPValue{Type: constant.ArrayType, IsNull: true}
	}
	return types.RESPValue{Type: constant.ArrayType, Array: list}
}

func (h* Handler) handleIncr(args[] string, isReplication bool) (types.RESPValue){
	if len(args) != 1 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'INCR' command"}
	}

	val, err := h.store.Incr(args[0])
	if err != nil {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR value is not an integer or out of range"}
	}

	if !isReplication {
		h.sendCommandToReplicas(constant.INCR, args)
	}
	return types.RESPValue{Type: constant.IntegerType, Int: val}
}

func (h* Handler) handleMulti(tx *txSession) (types.RESPValue){
	tx.inMulti = true
	tx.queue = nil
	return types.RESPValue{Type: constant.SimpleStringType, Str: "OK"}
}

func (h* Handler) handleExec(tx *txSession, flags FlagEntry, isReplication bool) (types.RESPValue){
	if !tx.inMulti {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR EXEC without MULTI"}
	}

	queued := tx.queue
	tx.inMulti = false
	tx.queue = nil

	ok := h.validateWatchedKeys(tx)
	if !ok {
		tx.watchedKeys = make(map[string]int)
		return types.RESPValue{Type: constant.ArrayType, IsNull: true}
	}

	if len(queued) == 0 {
		return types.RESPValue{Type: constant.ArrayType, Array: []types.RESPValue{}}
	}

	var finalResp []types.RESPValue

	for _, item := range queued {
		resp := h.handleCommand(item.cmd, item.args, tx, flags, isReplication)
		finalResp = append(finalResp, resp)
	}

	tx.watchedKeys = make(map[string]int)
	return types.RESPValue{Type: constant.ArrayType, Array: finalResp}
}

func (h* Handler) handleDiscard(tx *txSession) (types.RESPValue){
	if !tx.inMulti {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR DISCARD without MULTI",
		}
	}
	tx.inMulti = false
	tx.queue = nil
	tx.watchedKeys = make(map[string]int)
	return types.RESPValue{
		Type: constant.SimpleStringType,
		Str:  "OK",
	}
}

func (h* Handler) handleWatch(tx *txSession, args []string) (types.RESPValue){
	if len(args) == 0 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'WATCH' command"}
	}

	if tx.inMulti {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR WATCH inside MULTI is not allowed"}
	}

	h.store.mu.RLock()
	defer h.store.mu.RUnlock()

	for _, key:= range args {
		tx.watchedKeys[key] = h.store.currentKeyVersion[key]
	}

	return types.RESPValue{Type: constant.SimpleStringType, Str: "OK"}
}

func (h* Handler) handleUnwatch(tx *txSession, args []string) (types.RESPValue){
	if len(args) != 0 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'UNWATCH' command"}
	}

	tx.watchedKeys = make(map[string]int)
	return types.RESPValue{Type: constant.SimpleStringType, Str: "OK"}
}

func (h* Handler) handleInfo(args []string, flags FlagEntry) (types.RESPValue){
	if len(args) > 1 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'INFO' command"}
	}

	if len(args) == 0 || strings.EqualFold(args[0], constant.Replication) {
		return types.RESPValue{
			Type: constant.BulkStringType,
			Str:  replicationInfo(flags),
		}
	}

	return types.RESPValue{Type: constant.BulkStringType, Str: ""}
}

func (h* Handler) handleReplConf() (types.RESPValue){
	return types.RESPValue{Type: constant.SimpleStringType, Str: "OK"}
}

func (h *Handler) handleWait(args []string) types.RESPValue{
	if len(args) != 2 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'WAIT' command"}
	}

	expectedReplicasCount, err := strconv.Atoi(args[0])
	if err != nil || expectedReplicasCount < 0 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR value is not an integer or out of range"}
	}

	ms, err := strconv.ParseFloat(args[1], 64)
	if err != nil || ms < 0 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR value is not a float or out of range"}
	}

	h.mu.RLock()
	replicas := append([]net.Conn(nil), h.replicas...)
	pending := h.hasPendingWrites
	targetOffset := h.masterOffset
	h.mu.RUnlock()

	if len(replicas) == 0 || !pending {
		return types.RESPValue{Type: constant.IntegerType, Int: int64(len(replicas))}
	}

	getAck := []byte(makeReplicaData("REPLCONF", []string{"GETACK", "*"}))
	alive := make([]net.Conn, 0, len(replicas))
	failed := make(map[net.Conn]struct{})

	for _, conn := range replicas {
		if conn == nil {
			continue
		}
		_ = conn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
		written, writeErr := conn.Write(getAck)
		_ = conn.SetWriteDeadline(time.Time{})
		if writeErr != nil || written < len(getAck) {
			_ = conn.Close()
			failed[conn] = struct{}{}
			continue
		}
		alive = append(alive, conn)
	}

	if len(failed) > 0 {
		h.mu.Lock()
		filtered := h.replicas[:0]
		for _, conn := range h.replicas {
			if _, drop := failed[conn]; drop {
				delete(h.replicaAcks, conn)
				delete(h.replicaConns, conn)
				continue
			}
			filtered = append(filtered, conn)
		}
		clear(h.replicas[len(filtered):])
		h.replicas = filtered
		h.mu.Unlock()
	}

	if len(alive) == 0 {
		return types.RESPValue{Type: constant.IntegerType, Int: 0}
	}

	acked := h.countAckedReplicas(alive, targetOffset)
	if acked >= expectedReplicasCount || ms == 0 {
		h.clearPendingWriteStatus(alive, targetOffset)
		return types.RESPValue{Type: constant.IntegerType, Int: int64(acked)}
	}

	deadline := time.Now().Add(time.Duration(ms * float64(time.Millisecond)))
	for time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)

		acked = h.countAckedReplicas(alive, targetOffset)
		if acked >= expectedReplicasCount {
			break
		}
	}

	h.clearPendingWriteStatus(alive, targetOffset)
	return types.RESPValue{Type: constant.IntegerType, Int: int64(acked)}
}

func (h *Handler) handleConfig(args []string, flags FlagEntry) types.RESPValue{
	if len(args) != 2 {
		return types.RESPValue{Type: constant.ErrorType, Str: "ERR wrong number of arguments for 'Config' command"}
	}
	if strings.ToUpper(args[0]) != constant.GET {
		return types.RESPValue{Type: constant.ErrorType, Str: "Invalid argument for 'Config' command"}
	}
	resp := h.store.Config(args, flags)
	return resp
}

func (h *Handler) handleKeys(args []string) types.RESPValue{
	if len(args) != 1 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'KEYS' command",
		}
	}

	keys := h.store.Keys(args[0])
	arr := make([]types.RESPValue, len(keys))
	for i, k := range keys {
		arr[i] = types.RESPValue{Type: constant.BulkStringType, Str: k}
	}
	return types.RESPValue{Type: constant.ArrayType, Array: arr}
}

func (h *Handler) handleSubscribe(conn net.Conn, tx *txSession, args []string) []types.RESPValue{
	if len(args) == 0 {
		return []types.RESPValue{{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'SUBSCRIBE' command",
		}}
	}
	return h.Subscribe(conn, tx, args) 
}

func (h *Handler) handlePublish(args []string) types.RESPValue{
	if len(args) != 2 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'PUBLISH' command",
		}
	}

	resp := h.Publish(args)

	return types.RESPValue{Type: constant.IntegerType, Int: resp}
}

func (h *Handler) handleUnsubscribe(conn net.Conn, tx *txSession, args []string) []types.RESPValue{
	if len(args) < 1 {
		return []types.RESPValue{{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'UNSUBSCRIBE' command",
		}}
	}
	return h.Unsubscribe(conn, tx, args)
}

func (h *Handler) handleZAdd(args []string, isReplication bool) types.RESPValue{
	if len(args) != 3 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'ZADD' command",
		}
	}

	score, err := strconv.ParseFloat(args[1], 64)
	if err != nil {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR value is not a valid float",
		}
	}

	added, err := h.store.ZAdd(args[0], score, args[2])
	if err != nil {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  err.Error(),
		}
	}

	if !isReplication {
		h.sendCommandToReplicas(constant.ZADD, args)
	}
	return types.RESPValue{Type: constant.IntegerType, Int: added}
}

func (h *Handler) handleZRank(args []string) types.RESPValue{
	if len(args) != 2 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'ZRANK' command",
		}
	}

	rank := h.store.ZRank(args[0], args[1])
	if rank == -1 {
		return types.RESPValue{Type: constant.BulkStringType, IsNull: true}
	}
	return types.RESPValue{Type: constant.IntegerType, Int: rank}
}

func (h *Handler) handleZRange(args []string) types.RESPValue{
	if len(args) != 3 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'ZRANGE' command",
		}
	}

	startIdx, err := strconv.Atoi(args[1])
	if err != nil {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR value is not a valid int",
		}
	}

	endIdx, err := strconv.Atoi(args[2])
	if err != nil {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR value is not a valid int",
		}
	}

	members := h.store.ZRange(args[0], startIdx, endIdx)

	var resp []types.RESPValue
	for _, member:= range members {
		resp = append(resp, types.RESPValue{Type: constant.BulkStringType, Str: member})
	}

	return types.RESPValue{Type: constant.ArrayType, Array: resp}
}

func (h *Handler) handleZCard(args []string) types.RESPValue{
	if len(args) != 1 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'ZCARD' command",
		}
	}

	resp := h.store.ZCard(args[0])
	return types.RESPValue{Type: constant.IntegerType, Int: resp}
}

func (h *Handler) handleZScore(args []string) types.RESPValue{
	if len(args) != 2 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'ZSCORE' command",
		}
	}

	resp := h.store.ZScore(args[0], args[1])
	if len(resp) == 0 {
		return types.RESPValue{Type: constant.BulkStringType, IsNull: true}
	}
	return types.RESPValue{Type: constant.BulkStringType, Str: resp}
}

func (h *Handler) handleZRem(args []string, isReplication bool) types.RESPValue{
	if len(args) != 2 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'ZREM' command",
		}
	}

	resp := h.store.ZRem(args[0], args[1])

	if !isReplication {
		h.sendCommandToReplicas(constant.ZREM, args)
	}
	return types.RESPValue{Type: constant.IntegerType, Int: resp}
}

func (h *Handler) handleSetbit(args []string, isReplication bool) types.RESPValue{
	if len(args) != 3 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'SETBIT' command",
		}
	}

	offset, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil || offset < 0 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR bit offset is not an integer or out of range",
		}
	}

	value, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil || (value != 0 && value != 1) {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR bit is not an integer or out of range",
		}
	}
	resp := h.store.Setbit(args[0], offset, value)

	if !isReplication {
		h.sendCommandToReplicas(constant.SETBIT, args)
	}
	return types.RESPValue{Type: constant.IntegerType, Int: resp}
}

func (h *Handler) handleGetbit(args []string) types.RESPValue{
	if len(args) != 2 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'GETBIT' command",
		}
	}

	offset, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil || offset < 0 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR bit offset is not an integer or out of range",
		}
	}

	resp := h.store.Getbit(args[0], offset)
	return types.RESPValue{Type: constant.IntegerType, Int: resp}
}

func (h *Handler) handleStrlen(args []string) types.RESPValue{
	if len(args) != 1 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'STRLEN' command",
		}
	}

	resp := h.store.Strlen(args[0])
	return types.RESPValue{Type: constant.IntegerType, Int: resp}
}

func (h *Handler) handleBitcount(args[] string) types.RESPValue{
	var resp int64

	if len(args) == 1 {
		resp = h.store.Bitcount(args[0], -1, -1)
	} else if len(args) == 3 {
		startIdx, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil || startIdx < 0 {
			return types.RESPValue{
				Type: constant.ErrorType,
				Str:  "ERR bit offset is not an integer or out of range",
			}
		}
		endIdx, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil || endIdx < 0 {
			return types.RESPValue{
				Type: constant.ErrorType,
				Str:  "ERR bit offset is not an integer or out of range",
			}
		}
		resp = h.store.Bitcount(args[0], startIdx, endIdx)
	} else {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'BITCOUNT' command",
		}
	}
	return types.RESPValue{Type: constant.IntegerType, Int: resp}
}

func (h *Handler) handleBitop(args []string, isReplication bool) types.RESPValue{
	if len(args) < 3 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'BITOP' command",
		}
	}
	
	var resp int64
	cmdType := strings.ToUpper(args[0])
	switch cmdType {
	case constant.AND:
		resp = h.store.Bitop(constant.AND, args[1], args[2:])
	case constant.OR:
		resp = h.store.Bitop(constant.OR, args[1], args[2:])
	default:
		return types.RESPValue{
			Type: constant.ErrorType,
			Str: "ERR invalid argument in BITOP command",
		}
	} 

	if !isReplication {
		h.sendCommandToReplicas(constant.BITOP, args)
	}
	return types.RESPValue{Type: constant.IntegerType, Int: resp}
}

func (h *Handler) handleGeoadd(args []string, isReplication bool) types.RESPValue{
	if len(args) != 4 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'GEOADD' command",
		}
	}

	key := args[0]
	longitude, err1 := strconv.ParseFloat(args[1], 64)
	if err1 != nil {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR invalid longitude argument",
		}
	}
	latitude, err2 := strconv.ParseFloat(args[2], 64)
	if err2 != nil {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR invalid latitude argument",
		}
	}
	place := args[3]

	if errMsg := validateLatLong(longitude, latitude); errMsg != "" {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  errMsg,
		}
	}
	resp := h.store.Geoadd(key, longitude, latitude, place)

	if !isReplication {
		h.sendCommandToReplicas(constant.GEOADD, args)
	}
	return types.RESPValue{Type: constant.IntegerType, Int: resp}
}

func (h *Handler) handleGeopos(args []string) types.RESPValue{
	if len(args) < 2 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'GEOPOS' command",
		}
	}

	positions := h.store.Geopos(args[0], args[1:])
	resp := make([]types.RESPValue, 0, len(positions))

	for _, pos := range positions {
		if pos == nil {
			resp = append(resp, types.RESPValue{
				Type:   constant.ArrayType,
				IsNull: true,
			})
			continue
		}

		lonStr := strconv.FormatFloat(pos.Longitude, 'f', -1, 64)
		latStr := strconv.FormatFloat(pos.Latitude, 'f', -1, 64)
		resp = append(resp, types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: lonStr},
				{Type: constant.BulkStringType, Str: latStr},
			},
		})
	}

	return types.RESPValue{Type: constant.ArrayType, Array: resp}
}

func (h *Handler) handleGeodist(args []string) types.RESPValue{
	if len(args) != 3 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'GEODIST' command",
		}
	}

	dist, ok := h.store.Geodist(args[0], args[1], args[2])
	if !ok {
		return types.RESPValue{
			Type:   constant.BulkStringType,
			IsNull: true,
		}
	}

	return types.RESPValue{
		Type: constant.BulkStringType,
		Str:  strconv.FormatFloat(dist, 'f', -1, 64),
	}
}

func (h *Handler) handleGeosearch(args []string) types.RESPValue{
	if len(args) != 7 ||
		!strings.EqualFold(args[1], "FROMLONLAT") ||
		!strings.EqualFold(args[4], "BYRADIUS") {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'GEOSEARCH' command",
		}
	}

	centerLon, err1 := strconv.ParseFloat(args[2], 64)
	centerLat, err2 := strconv.ParseFloat(args[3], 64)
	radius, err3 := strconv.ParseFloat(args[5], 64)
	if err1 != nil || err2 != nil || err3 != nil ||
		math.IsNaN(centerLon) || math.IsInf(centerLon, 0) ||
		math.IsNaN(centerLat) || math.IsInf(centerLat, 0) ||
		math.IsNaN(radius) || math.IsInf(radius, 0) || radius < 0 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR value is not a valid float or out of range",
		}
	}

	factor, ok := unitToMeters(args[6])
	if !ok {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR unsupported unit provided. please use m, km, ft, mi",
		}
	}

	matches := h.store.Geosearch(args[0], centerLon, centerLat, radius*factor)
	resp := make([]types.RESPValue, 0, len(matches))
	for _, member := range matches {
		resp = append(resp, types.RESPValue{
			Type: constant.BulkStringType,
			Str:  member,
		})
	}

	return types.RESPValue{
		Type:  constant.ArrayType,
		Array: resp,
	}
}

func (h *Handler) handleAcl(args []string, tx *txSession) types.RESPValue{
	if len(args) < 1 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'ACL' command",
		}
	}

	switch {
	case strings.EqualFold(args[0], constant.WHOAMI):
		if len(args) != 1 {
			return types.RESPValue{
				Type: constant.ErrorType,
				Str:  "ERR wrong number of arguments for 'ACL WHOAMI' command",
			}
		}
		user := h.store.Whoami(args[0])
		if tx != nil && tx.authedUser != "" {
			user = tx.authedUser
		}
		return types.RESPValue{
			Type: constant.BulkStringType,
			Str:  user,
		}

	case strings.EqualFold(args[0], constant.GETUSER):
		if len(args) != 2 {
			return types.RESPValue{
				Type: constant.ErrorType,
				Str:  "ERR wrong number of arguments for 'ACL GETUSER' command",
			}
		}
		user, ok := h.store.GetUser(args[1])
		if !ok {
			return types.RESPValue{
				Type:   constant.BulkStringType,
				IsNull: true,
			}
		}

		flagItems := []types.RESPValue{}
		if user.Nopass {
			flagItems = append(flagItems, types.RESPValue{Type: constant.BulkStringType, Str: "nopass"})
		}

		passItems := make([]types.RESPValue, 0, len(user.Passwords))
		for _, p := range user.Passwords {
			passItems = append(passItems, types.RESPValue{Type: constant.BulkStringType, Str: p})
		}

		return types.RESPValue{
			Type: constant.ArrayType,
			Array: []types.RESPValue{
				{Type: constant.BulkStringType, Str: "flags"},
				{Type: constant.ArrayType, Array: flagItems},
				{Type: constant.BulkStringType, Str: "passwords"},
				{Type: constant.ArrayType, Array: passItems},
			},
		}

	case strings.EqualFold(args[0], constant.SETUSER):
		if len(args) < 3 {
			return types.RESPValue{
				Type: constant.ErrorType,
				Str:  "ERR wrong number of arguments for 'ACL SETUSER' command",
			}
		}
		if err := h.store.SetUser(args[1], args[2:]); err != nil {
			return types.RESPValue{
				Type: constant.ErrorType,
				Str:  "ERR " + err.Error(),
			}
		}
		return types.RESPValue{
			Type: constant.SimpleStringType,
			Str:  "OK",
		}

	default:
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR invalid argument for 'ACL' command",
		}
	}
}

func (h *Handler) handleAuth(args []string, tx *txSession) types.RESPValue{
	if len(args) != 2 {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "ERR wrong number of arguments for 'AUTH' command",
		}
	}
	resp := h.store.Auth(args[0], args[1])
	if !resp {
		return types.RESPValue{
			Type: constant.ErrorType,
			Str:  "WRONGPASS invalid username-password pair or user is disabled.",
		}
	}
	if tx != nil {
		tx.isAuthenticated = true
		tx.authedUser = args[0]
	}
	return types.RESPValue{
		Type: constant.SimpleStringType,
		Str:  "OK",
	}
}