package agent

import (
	"context"
	"encoding/json"
	"sync"
	"time"
)

type imEvent struct {
	Seq        uint64          `json:"seq"`
	ReceivedAt string          `json:"received_at"`
	Targets    []uint64        `json:"targets"`
	Payload    json.RawMessage `json:"payload"`
}

const eventCapacity = 512

// Each immutable event is retained once. A polling client supplies its own
// cursor, so slow or concurrent tabs never consume one another's events.
type eventLog struct {
	mu     sync.Mutex
	ring   []imEvent
	last   uint64
	notify chan struct{}
}

func (l *eventLog) publish(event imEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.last++
	event.Seq = l.last
	if len(l.ring) < eventCapacity {
		l.ring = append(l.ring, event)
	} else {
		l.ring[(event.Seq-1)%eventCapacity] = event
	}
	if l.notify != nil {
		close(l.notify)
		l.notify = nil
	}
}

// Reading and subscribing under the same lock avoids a lost wakeup.
func (l *eventLog) after(cursor uint64) ([]imEvent, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if cursor >= l.last {
		if l.notify == nil {
			l.notify = make(chan struct{})
		}
		return nil, l.notify
	}
	count := min(l.last-cursor, uint64(len(l.ring)))
	start := (l.last - count) % eventCapacity
	events := make([]imEvent, count)
	n := copy(events, l.ring[start:])
	copy(events[n:], l.ring[:count-uint64(n)])
	return events, nil
}

func (l *eventLog) wait(ctx context.Context, closed <-chan struct{}, cursor uint64, timeout time.Duration) []imEvent {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		events, notify := l.after(cursor)
		if len(events) > 0 {
			return events
		}
		select {
		case <-ctx.Done():
			return []imEvent{}
		case <-closed:
			return []imEvent{}
		case <-timer.C:
			return []imEvent{}
		case <-notify:
		}
	}
}
