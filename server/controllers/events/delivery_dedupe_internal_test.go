// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"testing"
	"time"

	. "github.com/runatlantis/atlantis/testing"
)

func TestDeliveryDeduper_Seen(t *testing.T) {
	d := NewDeliveryDeduper(time.Minute)

	Assert(t, !d.Seen("a"), "first delivery should not be seen")
	Assert(t, d.Seen("a"), "repeat delivery should be seen")
	Assert(t, !d.Seen("b"), "other delivery should not be seen")
}

func TestDeliveryDeduper_EmptyIDNeverSeen(t *testing.T) {
	d := NewDeliveryDeduper(time.Minute)

	Assert(t, !d.Seen(""), "empty delivery should not be seen")
	Assert(t, !d.Seen(""), "empty delivery should never be seen")
}

func TestDeliveryDeduper_Expires(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	d := NewDeliveryDeduper(10 * time.Minute)
	d.now = func() time.Time { return now }

	Assert(t, !d.Seen("a"), "first delivery should not be seen")
	now = now.Add(9 * time.Minute)
	Assert(t, d.Seen("a"), "delivery inside TTL should be seen")
	now = now.Add(time.Minute)
	Assert(t, !d.Seen("a"), "delivery after TTL should not be seen")
	Equals(t, 1, len(d.seen))
}

func TestDeliveryDeduper_PrunesExpired(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	d := NewDeliveryDeduper(time.Minute)
	d.now = func() time.Time { return now }

	d.Seen("a")
	d.Seen("b")
	now = now.Add(2 * time.Minute)
	d.Seen("c")
	Equals(t, 1, len(d.seen))
}

func TestDeliveryDeduper_Forget(t *testing.T) {
	d := NewDeliveryDeduper(time.Minute)

	d.Seen("a")
	d.Forget("a")
	Assert(t, !d.Seen("a"), "forgotten delivery should not be seen")
}
