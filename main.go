package main

import (
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	port = ":8080"
)

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

type queue struct {
	items   []string
	waiting []*waiter
}

type waiter struct {
	ch   chan string
	live uint32
}

func main() {
	srv := &broker{
		queues: make(map[string]*queue),
	}
	if err := http.ListenAndServe(port, srv); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func (b *broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.Trim(r.URL.Path, "/")
	if name == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	switch r.Method {
	case http.MethodPut:
		msg, ok := pickQuery(r, "v")
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		b.push(name, msg)
	case http.MethodGet:
		wait, ok := readTimeout(r)
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		msg, ok := b.pull(r, name, wait)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		_, _ = w.Write([]byte(msg))
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func pickQuery(r *http.Request, key string) (string, bool) {
	values, ok := r.URL.Query()[key]
	if !ok || len(values) == 0 {
		return "", false
	}
	return values[0], true
}

func readTimeout(r *http.Request) (time.Duration, bool) {
	raw, ok := pickQuery(r, "timeout")
	if !ok {
		return 0, true
	}

	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds < 0 {
		return 0, false
	}

	return time.Duration(seconds) * time.Second, true
}

func (b *broker) pull(r *http.Request, name string, wait time.Duration) (string, bool) {
	b.mu.Lock()
	q := b.queue(name)

	if len(q.items) > 0 {
		msg := q.items[0]
		q.items = q.items[1:]
		b.mu.Unlock()
		return msg, true
	}

	if wait == 0 {
		b.mu.Unlock()
		return "", false
	}

	w := &waiter{
		ch:   make(chan string, 1),
		live: 1,
	}
	q.waiting = append(q.waiting, w)
	b.mu.Unlock()

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case msg := <-w.ch:
		return msg, true
	case <-timer.C:
		if atomic.CompareAndSwapUint32(&w.live, 1, 0) {
			b.releaseWaiter(name, w)
			return "", false
		}

		return <-w.ch, true
	case <-r.Context().Done():
		if atomic.CompareAndSwapUint32(&w.live, 1, 0) {
			b.releaseWaiter(name, w)
			return "", false
		}

		return <-w.ch, true
	}
}

func (b *broker) push(name, msg string) {
	b.mu.Lock()
	q := b.queue(name)

	for len(q.waiting) > 0 {
		w := q.waiting[0]
		q.waiting = q.waiting[1:]
		if !atomic.CompareAndSwapUint32(&w.live, 1, 0) {
			continue
		}

		w.ch <- msg
		b.mu.Unlock()

		return
	}

	q.items = append(q.items, msg)
	b.mu.Unlock()
}

func (b *broker) releaseWaiter(name string, w *waiter) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.queues[name]
	if q == nil {
		return
	}

	for i, waiter := range q.waiting {
		if waiter == w {
			q.waiting = append(q.waiting[:i], q.waiting[i+1:]...)
			return
		}
	}
}

func (b *broker) queue(name string) *queue {
	if q := b.queues[name]; q != nil {
		return q
	}

	q := &queue{}
	b.queues[name] = q
	return q
}
