package server

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	constant "github.com/kshiti-24/go-redis-lite/internal/config"
)

func (s *Store) Whoami(username string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if username != "" {
		if _, ok := s.users[username]; ok {
			return username
		}
	}
	return constant.Default
}

func (s *Store) GetUser(username string) (ACLUser, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	user, ok := s.users[username]
	if !ok {
		return ACLUser{}, false
	}

	passwords := make([]string, len(user.Passwords))
	copy(passwords, user.Passwords)

	return ACLUser{
		Nopass:    user.Nopass,
		Passwords: passwords,
	}, true
}

func (s *Store) SetUser(username string, rules []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	user, ok := s.users[username]
	if !ok {
		user = &ACLUser{Nopass: true}
		s.users[username] = user
	}

	for _, rule := range rules {
		switch {
		case strings.HasPrefix(rule, ">"):
			secret := rule[1:]
			if secret == "" {
				return fmt.Errorf("Error in ACL SETUSER rule %q", rule)
			}
			hash := hashPassword(secret)
			if !containsString(user.Passwords, hash) {
				user.Passwords = append(user.Passwords, hash)
			}
			user.Nopass = false
		case rule == "nopass":
			user.Nopass = true
			user.Passwords = nil
		}
	}

	return nil
}

func hashPassword(plain string) string {
	sum := sha256.Sum256([]byte(plain))
	return hex.EncodeToString(sum[:])
}

func containsString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}

func (s *Store) Auth(username string, password string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	user, ok := s.users[username]
	if !ok {
		return false
	}
	hashedPassword := hashPassword(password)
	return slices.Contains(user.Passwords, hashedPassword)
}

func (s *Store) IsDefaultNoPass() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	user, ok := s.users[constant.Default]
	if !ok {
		return true
	}
	return user.Nopass
}