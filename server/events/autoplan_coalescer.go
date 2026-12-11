// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"fmt"
	"sync"

	"github.com/runatlantis/atlantis/server/events/models"
)

// AutoplanRequest is a single autoplan trigger received from a VCS webhook.
type AutoplanRequest struct {
	BaseRepo   models.Repo
	HeadRepo   models.Repo
	Pull       models.PullRequest
	User       models.User
	DeliveryID string
}

// AutoplanDecision is the outcome of submitting an AutoplanRequest to an
// AutoplanCoalescer.
type AutoplanDecision int

const (
	// AutoplanRunNow means the caller now owns the pull and must run the
	// request, then drain queued requests with Next until it returns nil.
	AutoplanRunNow AutoplanDecision = iota
	// AutoplanDuplicate means an autoplan for the same head commit is already
	// running or queued, so the request was dropped.
	AutoplanDuplicate
	// AutoplanQueued means an autoplan for a different head commit is running.
	// The request replaced any previously queued request and will be run by
	// the owner once the current autoplan finishes.
	AutoplanQueued
)

type autoplanEntry struct {
	runningSHA string
	pending    *AutoplanRequest
}

// AutoplanCoalescer serialises autoplans per pull request so that duplicate
// or back-to-back webhooks (for example a duplicated "opened" event, or
// "opened" followed quickly by "synchronize") don't race for the pull-level
// plan lock. At most one autoplan runs per pull. Requests for the commit that
// is already running or queued are dropped. A request for a different commit
// replaces whatever is queued, so only the latest one runs next.
type AutoplanCoalescer struct {
	mutex   sync.Mutex
	entries map[string]*autoplanEntry
}

// NewAutoplanCoalescer is a constructor.
func NewAutoplanCoalescer() *AutoplanCoalescer {
	return &AutoplanCoalescer{entries: make(map[string]*autoplanEntry)}
}

// AutoplanKey returns the coalescing key for a pull request.
func AutoplanKey(repoFullName string, pullNum int) string {
	return fmt.Sprintf("%d:%s#%d", len(repoFullName), repoFullName, pullNum)
}

// Submit registers req. It returns the decision and the head commit of the
// autoplan that is currently running (empty when the decision is
// AutoplanRunNow).
func (c *AutoplanCoalescer) Submit(key string, req AutoplanRequest) (AutoplanDecision, string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	entry, exists := c.entries[key]
	if !exists {
		c.entries[key] = &autoplanEntry{runningSHA: req.Pull.HeadCommit}
		return AutoplanRunNow, ""
	}
	if req.Pull.HeadCommit == entry.runningSHA || (entry.pending != nil && req.Pull.HeadCommit == entry.pending.Pull.HeadCommit) {
		return AutoplanDuplicate, entry.runningSHA
	}
	queued := req
	entry.pending = &queued
	return AutoplanQueued, entry.runningSHA
}

// Next pops the queued request for key and marks it as running. When nothing
// is queued it releases the pull and returns nil. Only the owner (the caller
// that received AutoplanRunNow) may call Next.
func (c *AutoplanCoalescer) Next(key string) *AutoplanRequest {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	entry, exists := c.entries[key]
	if !exists {
		return nil
	}
	if entry.pending == nil {
		delete(c.entries, key)
		return nil
	}
	next := entry.pending
	entry.pending = nil
	entry.runningSHA = next.Pull.HeadCommit
	return next
}

// Release unconditionally releases the pull, dropping anything queued. The
// owner uses it to clean up when it exits without draining, for example
// after a panic.
func (c *AutoplanCoalescer) Release(key string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	delete(c.entries, key)
}
