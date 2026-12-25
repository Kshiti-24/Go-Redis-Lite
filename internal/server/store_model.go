package server

import (
	"net"
	"sync"
	"time"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

type entry struct {
	val       string
	expiresAt time.Time
}

type streamEntry struct {
	entryID string
	data map[string]string
}

type streamID struct {
	ms  uint64
	seq uint64
	autoMs bool
	autoSeq bool
}

type queueEntry struct {
	cmd string
	args []string
}

type FlagEntry struct {
	Port     int
	Replicaof string
	Dir string
	Dbfilename string
	Appendonly string
	Appenddirname string
	Appendfilename string
	Appendfsync string
}

type PubSubEntry struct {
	mu sync.Mutex
	SubscribedChans map[string]map[net.Conn]struct{}
}

func NewPubSubEntry() PubSubEntry {
	return PubSubEntry{
		SubscribedChans: make(map[string]map[net.Conn]struct{}),
	}
}

type zsetEntry struct {
	member string
	score  float64
}

type ZSet struct {
	dict  map[string]float64
	items []zsetEntry
}

func NewZSet() *ZSet {
	return &ZSet{
		dict: make(map[string]float64),
	}
}

type Coordinates struct {
	Latitude  float64
	Longitude float64
}

type ACLUser struct {
	Nopass    bool
	Passwords []string
}

func newDefaultACLUsers() map[string]*ACLUser {
	return map[string]*ACLUser{
		constant.Default: {
			Nopass:    true,
			Passwords: nil,
		},
	}
}

type txSession struct {
	inMulti bool
	queue   []queueEntry
	watchedKeys map[string]int
	inSubscribedMode bool
	subscribedChans map[string]struct{}
	isAuthenticated bool
	authedUser      string
}

func NewTxSession() *txSession {
	return &txSession{
		watchedKeys: make(map[string]int),
		subscribedChans: make(map[string]struct{}),
	}
}

type Store struct {
	mu                sync.RWMutex
	data              map[string]entry
	lists             map[string][]string
	waiters           map[string][]chan string
	streams           map[string][]streamEntry
	streamWaiterCh    map[string][]chan string
	currentKeyVersion map[string]int
	zsets             map[string]*ZSet
	users             map[string]*ACLUser
}

func NewStore() *Store {
	return &Store{
		data:              make(map[string]entry),
		lists:             make(map[string][]string),
		waiters:           make(map[string][]chan string),
		streams:           make(map[string][]streamEntry),
		streamWaiterCh:    make(map[string][]chan string),
		currentKeyVersion: make(map[string]int),
		zsets:             make(map[string]*ZSet),
		users:             newDefaultACLUsers(),
	}
}