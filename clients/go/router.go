package redis

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	r "github.com/redis/go-redis/v9"
)

const (
	slots = 16384
	again = time.Minute // until a server that has no shards to offer is asked again
	soon  = time.Second // until one that was not there is
	wait  = time.Second // for one that does not answer; only the goroutine that asks waits
)

var crc = func() (t [256]uint16) {
	for i := range t {
		c := uint16(i) << 8
		for range 8 {
			if c&0x8000 != 0 {
				c = c<<1 ^ 0x1021
			} else {
				c <<= 1
			}
		}
		t[i] = c
	}
	return
}()

// slot is the CRC16 (XMODEM) of the key, or of what is in its first {}, modulo 16384.
func slot[T string | []byte](key T) int {
	from, to := 0, len(key)
	for i := range len(key) {
		if key[i] != '{' {
			continue
		}
		for j := i + 1; j < len(key); j++ {
			if key[j] == '}' {
				if j > i+1 {
					from, to = i+1, j
				}
				break
			}
		}
		break
	}
	var c uint16
	for i := from; i < to; i++ {
		c = c<<8 ^ crc[byte(c>>8)^key[i]]
	}
	return int(c) % slots
}

func shardOf(slot, n int) int { return min(slot/(slots/n), n-1) }

// router is a hook of the client: a command about one key does not go on to the client's own pool but to
// the client of the shard.
type router struct {
	client *r.Client
	opt    r.Options
	shards atomic.Pointer[[]*r.Client] // nil: none known, all as in go-redis
	due    atomic.Int64                // when to ask again (Unix, ns)
	others atomic.Bool                 // hooks that are on the client alone: they are to see everything

	mu     sync.Mutex
	built  bool              // our own AddHook is done
	inEach bool              // in each: hooks added now are on the shards too
	fs     []func(*r.Client) // what each was given
}

var _ r.Hook = (*router)(nil)

func newRouter(c *r.Client, o *r.Options) {
	h := &router{client: c, opt: *o}
	c.AddHook(h)
	h.mu.Lock()
	h.built = true
	h.mu.Unlock()
}

// probe is a command that goes no further than the router, and has it afterwards.
type probe struct {
	*r.Cmd
	found *router
}

// routerOf is the router of the client, which has no field for it.
func routerOf(c *r.Client) *router {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // (where there is none it is not to be sent)
	p := &probe{Cmd: r.NewCmd(ctx, "dreads", "shards")}
	c.Process(ctx, p)
	return p.found
}

func (h *router) DialHook(next r.DialHook) r.DialHook { return next }

func (h *router) ProcessPipelineHook(next r.ProcessPipelineHook) r.ProcessPipelineHook { return next }

// ProcessHook is called for the client (by AddHook) and again for each Conn, Tx and new connection of it.
// What is sent on one of those belongs there and nowhere else.
func (h *router) ProcessHook(next r.ProcessHook) r.ProcessHook {
	if !byAddHook() {
		return next
	}
	if h.built && !h.inEach {
		h.others.Store(true)
	}
	return func(ctx context.Context, cmd r.Cmder) error {
		if p, ok := cmd.(*probe); ok {
			p.found = h
			return nil
		}
		if shards := h.shards.Load(); shards != nil {
			return h.process(ctx, cmd, *shards, next)
		}
		now := time.Now()
		if d := h.due.Load(); now.UnixNano() >= d && h.due.CompareAndSwap(d, now.Add(again).UnixNano()) {
			go h.ask()
		}
		return next(ctx, cmd)
	}
}

func byAddHook() bool {
	var pc [8]uintptr
	frames := runtime.CallersFrames(pc[:runtime.Callers(2, pc[:])])
	for {
		f, more := frames.Next()
		if strings.HasSuffix(f.Function, ".AddHook") {
			return true
		}
		if !more {
			return false
		}
	}
}

func (h *router) process(ctx context.Context, cmd r.Cmder, shards []*r.Client, next r.ProcessHook) error {
	args := cmd.Args()
	if len(args) < 2 || h.others.Load() {
		return next(ctx, cmd)
	}
	name, _ := args[0].(string)
	if !oneKey[name] && !oneKey[strings.ToLower(name)] {
		return next(ctx, cmd)
	}
	var s int
	switch key := args[1].(type) {
	case string:
		s = slot(key)
	case []byte:
		s = slot(key)
	default:
		return next(ctx, cmd)
	}
	// Close is not told to a hook, but a client that is closed has no connections. One that has let go of
	// them all for idleness opens another here.
	if h.client.PoolStats().TotalConns == 0 {
		err := next(ctx, cmd)
		if errors.Is(err, r.ErrClosed) {
			h.lost(shards, 0)
		}
		return err
	}
	err := shards[shardOf(s, len(shards))].Process(ctx, cmd)
	if err == nil || !gone(err) {
		return err
	}
	h.lost(shards, time.Minute) // it may have been restarted with others
	var op *net.OpError
	if (errors.Is(err, r.ErrClosed) || errors.As(err, &op) && op.Op == "dial") && ctx.Err() == nil {
		cmd.SetErr(nil)
		return next(ctx, cmd) // (it was never sent)
	}
	return err
}

func gone(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) || errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, r.ErrClosed)
}

// lost forgets the shards. Commands of others may be on their way to them: so long they stay open.
func (h *router) lost(were []*r.Client, open time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if p := h.shards.Load(); p == nil || &(*p)[0] != &were[0] {
		return
	}
	h.shards.Store(nil)
	h.due.Store(0)
	end := func() {
		for _, c := range were {
			c.Close()
		}
	}
	if open == 0 {
		end()
	} else {
		time.AfterFunc(open, end)
	}
}

func (h *router) each(c *r.Client, f func(*r.Client)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.inEach = true
	defer func() { h.inEach = false }()
	f(c)
	h.fs = append(h.fs, f)
	if p := h.shards.Load(); p != nil {
		for _, s := range *p {
			f(s)
		}
	}
}

type told struct {
	id     string
	shards []string
}

// at asks the server at addr for its id and the addresses of its shards.
func (h *router) at(addr string) (t told, err error) {
	o := h.opt
	o.Addr, o.MaxRetries, o.DialerRetries, o.PoolSize, o.MinIdleConns = addr, -1, 1, 1, 0
	o.DialTimeout, o.ReadTimeout, o.WriteTimeout = wait, wait, wait
	c := r.NewClient(&o)
	defer c.Close()
	a, err := c.Do(context.Background(), "dreads", "shards").Result()
	if err != nil {
		return t, err
	}
	m := map[string]any{}
	switch a := a.(type) {
	case []any:
		for i := 0; i+1 < len(a); i += 2 {
			if k, ok := a[i].(string); ok {
				m[k] = a[i+1]
			}
		}
	case map[any]any:
		for k, v := range a {
			if k, ok := k.(string); ok {
				m[k] = v
			}
		}
	}
	if n, _ := m["slots"].(int64); n != slots {
		return t, nil
	}
	t.id, _ = m["id"].(string)
	l, _ := m["shards"].([]any)
	for _, x := range l {
		s, _ := x.(string)
		t.shards = append(t.shards, s)
	}
	return t, nil
}

func (h *router) ask() {
	t, err := h.at(h.opt.Addr)
	if err != nil {
		if gone(err) {
			h.due.Store(time.Now().Add(soon).UnixNano())
		}
		return // (or not a dreads, or not allowed to ask: all the same)
	}
	if t.id == "" || len(t.shards) < 2 {
		return
	}
	for _, addr := range t.shards { // behind a port mapping they may be out of reach, or be another's
		if s, err := h.at(addr); err != nil || s.id != t.id {
			if err != nil && gone(err) && addr != t.shards[0] {
				h.due.Store(time.Now().Add(soon).UnixNano())
			}
			return
		}
	}
	shards := make([]*r.Client, len(t.shards))
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, addr := range t.shards {
		o := h.opt
		o.Addr, o.DialerRetries = addr, 1 // (one that is gone: by the usual port, and soon)
		shards[i] = r.NewClient(&o)
		for _, f := range h.fs {
			f(shards[i])
		}
	}
	h.shards.Store(&shards)
}
