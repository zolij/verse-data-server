package server

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
)

type credential struct {
	ID   string `json:"id"`
	Key  string `json:"key"`
	Role string `json:"role"`
}

type credentialFile struct {
	Credentials []credential `json:"credentials"`
}

type credentialEntry struct {
	id, role string
	hash     [32]byte
}

type credentials struct {
	mu            sync.RWMutex
	entries       []credentialEntry
	reserveRemote bool
}

func (c *credentials) load(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		c.clear()
		return fmt.Errorf("read credentials: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var file credentialFile
	if err = dec.Decode(&file); err != nil {
		c.clear()
		return fmt.Errorf("decode credentials: %w", err)
	}
	if err = dec.Decode(new(any)); err != io.EOF {
		c.clear()
		return errors.New("credentials contain trailing data")
	}
	if len(file.Credentials) == 0 {
		c.clear()
		return errors.New("credentials must not be empty")
	}
	entries := make([]credentialEntry, 0, len(file.Credentials))
	seenHashes := make(map[[32]byte]bool)
	seenIDs := make(map[string]bool)
	for _, v := range file.Credentials {
		if v.ID == "" || strings.TrimSpace(v.ID) != v.ID || len(v.ID) > 128 ||
			(c.reserveRemote && strings.HasPrefix(v.ID, "remote:")) ||
			len(v.Key) < 32 || len(v.Key) > 512 || strings.ContainsAny(v.Key, " \t\r\n") ||
			(v.Role != "writer" && v.Role != "reader") || seenIDs[v.Role+"\x00"+v.ID] {
			c.clear()
			return errors.New("invalid or duplicate credential")
		}
		hash := sha256.Sum256([]byte(v.Key))
		if seenHashes[hash] {
			c.clear()
			return errors.New("duplicate credential key")
		}
		seenHashes[hash] = true
		seenIDs[v.Role+"\x00"+v.ID] = true
		entries = append(entries, credentialEntry{id: v.ID, role: v.Role, hash: hash})
	}
	c.mu.Lock()
	c.entries = entries
	c.mu.Unlock()
	return nil
}

func (c *credentials) available() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries) > 0
}

func (c *credentials) clear() {
	c.mu.Lock()
	c.entries = nil
	c.mu.Unlock()
}

func (c *credentials) authorize(header, role string) (credentialEntry, bool) {
	if !strings.HasPrefix(header, "Bearer ") {
		return credentialEntry{}, false
	}
	key := strings.TrimPrefix(header, "Bearer ")
	if len(key) < 32 || len(key) > 512 {
		return credentialEntry{}, false
	}
	hash := sha256.Sum256([]byte(key))
	c.mu.RLock()
	defer c.mu.RUnlock()
	var result credentialEntry
	var found bool
	for _, entry := range c.entries {
		if subtle.ConstantTimeCompare(hash[:], entry.hash[:]) == 1 && entry.role == role {
			result, found = entry, true
		}
	}
	return result, found
}

func (c *credentials) valid(entry credentialEntry) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, current := range c.entries {
		if current.id == entry.id && current.role == entry.role &&
			subtle.ConstantTimeCompare(current.hash[:], entry.hash[:]) == 1 {
			return true
		}
	}
	return false
}
