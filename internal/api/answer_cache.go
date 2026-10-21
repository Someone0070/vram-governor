package api

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"sync"
	"time"
)

type answerEntry struct {
	key     string
	body    []byte
	expires time.Time
}
type answerCache struct {
	mu      sync.Mutex
	entries map[string]*list.Element
	lru     list.List
	bytes   int64
	now     func() time.Time
}

func (c *answerCache) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}
func (c *answerCache) remove(e *list.Element) {
	v := e.Value.(answerEntry)
	delete(c.entries, v.key)
	c.bytes -= int64(len(v.key) + len(v.body))
	c.lru.Remove(e)
}
func (c *answerCache) get(key string) ([]byte, bool) {
	if key == "" {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[key]
	if e == nil {
		return nil, false
	}
	v := e.Value.(answerEntry)
	if !c.clock().Before(v.expires) {
		c.remove(e)
		return nil, false
	}
	c.lru.MoveToFront(e)
	return append([]byte(nil), v.body...), true
}
func (c *answerCache) put(key string, body []byte, ttl time.Duration, limit int64) {
	if key == "" || len(body) == 0 || ttl <= 0 || int64(len(key)+len(body)) > limit {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[string]*list.Element{}
	}
	if e := c.entries[key]; e != nil {
		c.remove(e)
	}
	now := c.clock()
	for e := c.lru.Back(); e != nil; {
		prev := e.Prev()
		if !now.Before(e.Value.(answerEntry).expires) {
			c.remove(e)
		}
		e = prev
	}
	size := int64(len(key) + len(body))
	for c.bytes+size > limit {
		e := c.lru.Back()
		if e == nil {
			return
		}
		c.remove(e)
	}
	e := c.lru.PushFront(answerEntry{key, append([]byte(nil), body...), now.Add(ttl)})
	c.entries[key] = e
	c.bytes += size
}
func answerKey(principal, path string, raw []byte) string {
	var b map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if decoder.Decode(&b) != nil {
		return ""
	}
	if g, ok := b["governor"].(map[string]any); ok {
		if cache, ok := g["cache"].(bool); ok && !cache {
			return ""
		}
		// Control operations must always reach their handlers.
		if _, ok := g["cancel"]; ok {
			return ""
		}
	}
	deterministic := false
	if t, ok := b["temperature"].(json.Number); ok {
		v, e := t.Float64()
		deterministic = e == nil && v == 0
	}
	// llama.cpp uses a negative/random sentinel seed: it is not deterministic.
	if s, ok := b["seed"].(json.Number); ok {
		v, e := strconv.ParseUint(string(s), 10, 32)
		deterministic = deterministic || e == nil && v < 4294967295
	}
	if !deterministic {
		return ""
	}
	model, _ := b["model"].(string)
	if model == "" {
		return ""
	}
	canonical, _ := json.Marshal(b)
	h := sha256.Sum256(append([]byte(principal+"\x00"+path+"\x00"+model+"\x00"), canonical...))
	return hex.EncodeToString(h[:])
}
func (s *Server) answerCacheLimits() (time.Duration, int64) {
	ttl, limit := time.Hour, int64(64<<20)
	if s.cfg != nil {
		if value, e := time.ParseDuration(s.cfg.DuplicateCacheTTL); e == nil && value > 0 {
			ttl = value
		}
		if s.cfg.DuplicateCacheBytes > 0 {
			limit = s.cfg.DuplicateCacheBytes
		}
	}
	return ttl, limit
}
