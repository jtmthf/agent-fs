package engine

import (
	"strings"
	"sync"
	"sync/atomic"
)

// EventOp is the kind of namespace change.
type EventOp string

const (
	EventCreate EventOp = "create"
	EventRemove EventOp = "remove"
	EventRename EventOp = "rename"
	EventWrite  EventOp = "write"
	EventCommit EventOp = "commit"
	EventReady  EventOp = "ready" // subscription established
)

// Event is a change notification. Delivery is best-effort: slow
// subscribers drop events (counted in Dropped) rather than block writers.
type Event struct {
	Path string  `json:"path"`
	Op   EventOp `json:"op"`
}

type watcher struct {
	prefix  string
	ch      chan Event
	dropped atomic.Int64
}

type watchers struct {
	mu   sync.Mutex
	list []*watcher
}

// Watch subscribes to changes under prefix ("" or "/" for everything). The
// returned cancel function must be called to release the subscription.
func (v *Volume) Watch(prefix string) (<-chan Event, func()) {
	prefix = "/" + strings.Trim(prefix, "/")
	w := &watcher{prefix: prefix, ch: make(chan Event, 1024)}
	v.watchers.mu.Lock()
	v.watchers.list = append(v.watchers.list, w)
	v.watchers.mu.Unlock()
	return w.ch, func() {
		v.watchers.mu.Lock()
		defer v.watchers.mu.Unlock()
		for i, x := range v.watchers.list {
			if x == w {
				v.watchers.list = append(v.watchers.list[:i], v.watchers.list[i+1:]...)
				close(w.ch)
				return
			}
		}
	}
}

func (ws *watchers) closeAll() {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	for _, w := range ws.list {
		close(w.ch)
	}
	ws.list = nil
}

// notify publishes an event for name in directory d. Caller holds v.mu.
func (v *Volume) notify(d *node, name string, op EventOp) {
	v.watchers.mu.Lock()
	defer v.watchers.mu.Unlock()
	if len(v.watchers.list) == 0 {
		return
	}
	p := v.pathOf(d)
	if p == "/" {
		p = "/" + name
	} else {
		p = p + "/" + name
	}
	v.publishEvent(Event{Path: p, Op: op})
}

func (v *Volume) publishEvent(e Event) {
	for _, w := range v.watchers.list {
		if w.prefix != "/" && e.Path != w.prefix && !strings.HasPrefix(e.Path, w.prefix+"/") {
			continue
		}
		select {
		case w.ch <- e:
		default:
			w.dropped.Add(1)
		}
	}
}

// pathOf returns the absolute path of a materialised directory or
// non-linked node ("?" segments for detached nodes).
func (v *Volume) pathOf(n *node) string {
	if n == v.root {
		return "/"
	}
	var parts []string
	for c := n; c != nil && c != v.root; c = c.parent {
		if c.parent == nil {
			parts = append(parts, "?")
			break
		}
		parts = append(parts, c.name)
	}
	var b strings.Builder
	for i := len(parts) - 1; i >= 0; i-- {
		b.WriteByte('/')
		b.WriteString(parts[i])
	}
	return b.String()
}
