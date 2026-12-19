package agent

import (
	"testing"
	"time"
)

func TestEventLogWindowAndIndependentCursors(t *testing.T) {
	var log eventLog
	for i := 0; i < eventCapacity+37; i++ {
		log.publish(imEvent{})
	}
	window, _ := log.after(0)
	if len(window) != eventCapacity || window[0].Seq != 38 {
		t.Fatalf("retained %d events from %d", len(window), window[0].Seq)
	}
	for i, event := range window {
		if event.Seq != uint64(i+38) {
			t.Fatalf("event %d out of order: %d", i, event.Seq)
		}
	}
	last := window[len(window)-1].Seq
	recent, _ := log.after(last - 2)
	if len(recent) != 2 || recent[0].Seq != last-1 || recent[1].Seq != last {
		t.Fatalf("recent %+v", recent)
	}
	_, a := log.after(last)
	_, b := log.after(last)
	log.publish(imEvent{})
	for _, notify := range []<-chan struct{}{a, b} {
		select {
		case <-notify:
		default:
			t.Fatal("poll missed wakeup")
		}
		events, _ := log.after(last)
		if len(events) != 1 || events[0].Seq != last+1 {
			t.Fatalf("new events %+v", events)
		}
	}
	if window[0].Seq != 38 {
		t.Fatal("ring overwrite changed previous response")
	}
}

func TestPollingReleasesOnPublishOrDisconnect(t *testing.T) {
	var log eventLog
	closed := make(chan struct{})
	result := make(chan []imEvent, 2)
	for range 2 {
		go func() { result <- log.wait(t.Context(), closed, 0, time.Second) }()
	}
	log.publish(imEvent{})
	for range 2 {
		events := <-result
		if len(events) != 1 || events[0].Seq != 1 {
			t.Fatalf("poll returned %+v", events)
		}
	}
	close(closed)
	if events := log.wait(t.Context(), closed, 1, time.Second); events == nil || len(events) != 0 {
		t.Fatalf("closed poll %+v", events)
	}
}
