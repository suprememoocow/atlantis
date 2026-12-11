// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package events_test

import (
	"testing"

	"github.com/runatlantis/atlantis/server/events"
	"github.com/runatlantis/atlantis/server/events/models"
	. "github.com/runatlantis/atlantis/testing"
)

func autoplanRequestForHead(head string, deliveryID string) events.AutoplanRequest {
	return events.AutoplanRequest{
		Pull:       models.PullRequest{Num: 1, HeadCommit: head},
		DeliveryID: deliveryID,
	}
}

func TestAutoplanCoalescer_FirstRequestRuns(t *testing.T) {
	c := events.NewAutoplanCoalescer()
	key := events.AutoplanKey("owner/repo", 1)

	decision, running := c.Submit(key, autoplanRequestForHead("aaa", "d1"))
	Equals(t, events.AutoplanRunNow, decision)
	Equals(t, "", running)

	Assert(t, c.Next(key) == nil, "expected nothing queued")

	// Once drained the pull is released, so the same head runs again.
	decision, _ = c.Submit(key, autoplanRequestForHead("aaa", "d2"))
	Equals(t, events.AutoplanRunNow, decision)
}

func TestAutoplanCoalescer_SameHeadIsDuplicate(t *testing.T) {
	c := events.NewAutoplanCoalescer()
	key := events.AutoplanKey("owner/repo", 1)

	decision, _ := c.Submit(key, autoplanRequestForHead("aaa", "d1"))
	Equals(t, events.AutoplanRunNow, decision)

	decision, running := c.Submit(key, autoplanRequestForHead("aaa", "d2"))
	Equals(t, events.AutoplanDuplicate, decision)
	Equals(t, "aaa", running)

	Assert(t, c.Next(key) == nil, "duplicate should not be queued")
}

func TestAutoplanCoalescer_DifferentHeadIsQueued(t *testing.T) {
	c := events.NewAutoplanCoalescer()
	key := events.AutoplanKey("owner/repo", 1)

	c.Submit(key, autoplanRequestForHead("aaa", "d1"))
	decision, running := c.Submit(key, autoplanRequestForHead("bbb", "d2"))
	Equals(t, events.AutoplanQueued, decision)
	Equals(t, "aaa", running)

	// A duplicate of the queued head is dropped.
	decision, _ = c.Submit(key, autoplanRequestForHead("bbb", "d3"))
	Equals(t, events.AutoplanDuplicate, decision)

	next := c.Next(key)
	Assert(t, next != nil, "expected queued request")
	Equals(t, "bbb", next.Pull.HeadCommit)
	Equals(t, "d2", next.DeliveryID)

	// bbb is now running.
	decision, running = c.Submit(key, autoplanRequestForHead("bbb", "d4"))
	Equals(t, events.AutoplanDuplicate, decision)
	Equals(t, "bbb", running)

	Assert(t, c.Next(key) == nil, "expected nothing queued")
}

func TestAutoplanCoalescer_LatestQueuedWins(t *testing.T) {
	c := events.NewAutoplanCoalescer()
	key := events.AutoplanKey("owner/repo", 1)

	c.Submit(key, autoplanRequestForHead("aaa", "d1"))
	c.Submit(key, autoplanRequestForHead("bbb", "d2"))
	decision, _ := c.Submit(key, autoplanRequestForHead("ccc", "d3"))
	Equals(t, events.AutoplanQueued, decision)

	next := c.Next(key)
	Assert(t, next != nil, "expected queued request")
	Equals(t, "ccc", next.Pull.HeadCommit)
	Assert(t, c.Next(key) == nil, "expected only the latest request to be queued")
}

func TestAutoplanCoalescer_PullsAreIndependent(t *testing.T) {
	c := events.NewAutoplanCoalescer()

	decision, _ := c.Submit(events.AutoplanKey("owner/repo", 1), autoplanRequestForHead("aaa", "d1"))
	Equals(t, events.AutoplanRunNow, decision)
	decision, _ = c.Submit(events.AutoplanKey("owner/repo", 2), autoplanRequestForHead("aaa", "d2"))
	Equals(t, events.AutoplanRunNow, decision)
	decision, _ = c.Submit(events.AutoplanKey("owner/other", 1), autoplanRequestForHead("aaa", "d3"))
	Equals(t, events.AutoplanRunNow, decision)
}

func TestAutoplanCoalescer_ReleaseDropsQueued(t *testing.T) {
	c := events.NewAutoplanCoalescer()
	key := events.AutoplanKey("owner/repo", 1)

	c.Submit(key, autoplanRequestForHead("aaa", "d1"))
	c.Submit(key, autoplanRequestForHead("bbb", "d2"))
	c.Release(key)

	Assert(t, c.Next(key) == nil, "expected released pull to have nothing queued")
	decision, _ := c.Submit(key, autoplanRequestForHead("aaa", "d3"))
	Equals(t, events.AutoplanRunNow, decision)
}
