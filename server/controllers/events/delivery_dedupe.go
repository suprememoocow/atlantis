// Copyright 2026 The Atlantis Authors
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"sync"
	"time"
)

// DefaultDeliveryDedupeTTL is how long a webhook delivery ID is remembered.
const DefaultDeliveryDedupeTTL = 10 * time.Minute

// DeliveryDeduper remembers recently handled webhook delivery IDs so that the
// same delivery (for example a GitHub X-Github-Delivery GUID) is only
// processed once within the TTL.
//
// GitHub reuses the original delivery GUID when a delivery is redelivered,
// including manual redeliveries from the webhook settings UI. A redelivery of
// a successfully handled delivery within the TTL is therefore ignored. Failed
// deliveries are forgotten so that they can be retried.
type DeliveryDeduper struct {
	mutex sync.Mutex
	ttl   time.Duration
	now   func() time.Time
	seen  map[string]time.Time
}

// NewDeliveryDeduper is a constructor.
func NewDeliveryDeduper(ttl time.Duration) *DeliveryDeduper {
	return &DeliveryDeduper{
		ttl:  ttl,
		now:  time.Now,
		seen: make(map[string]time.Time),
	}
}

// Seen records id and reports whether it was already recorded within the TTL.
// An empty id is never considered seen.
func (d *DeliveryDeduper) Seen(id string) bool {
	if id == "" {
		return false
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()

	now := d.now()
	for key, at := range d.seen {
		if now.Sub(at) >= d.ttl {
			delete(d.seen, key)
		}
	}
	if _, exists := d.seen[id]; exists {
		return true
	}
	d.seen[id] = now
	return false
}

// Forget removes id so that a later delivery with the same id is processed.
func (d *DeliveryDeduper) Forget(id string) {
	if id == "" {
		return
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()

	delete(d.seen, id)
}
