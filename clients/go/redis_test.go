package redis_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	redis "github.com/caetanus/dreads/clients/go"
	"github.com/caetanus/dreads/clients/go/dreadstest"
	goredis "github.com/redis/go-redis/v9"
)

const shards = 4

var ctx = context.Background()

// freePorts are n in a row, below those that the system gives out by itself.
func freePorts(t testing.TB, n int) int {
next:
	for base := 24000 + os.Getpid()%6000; base < 32000; base += n {
		for i := range n {
			l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", base+i))
			if err != nil {
				continue next
			}
			defer l.Close()
		}
		return base
	}
	t.Fatal("no free ports")
	return 0
}

func sharded(t testing.TB, port int, more ...string) (*dreadstest.Server, int) {
	if port == 0 {
		port = freePorts(t, shards+1)
	}
	s := dreadstest.Start(t, append([]string{"--port", fmt.Sprint(port), "--shards", fmt.Sprint(shards),
		"--shard-port-base", fmt.Sprint(port + 1)}, more...)...)
	for i := range shards { // the first answers a moment before the last is there
		for {
			c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port+1+i))
			if err == nil {
				c.Close()
				break
			}
			time.Sleep(time.Millisecond)
		}
	}
	return s, port
}

func client(t testing.TB, port int, o redis.Options) *redis.Client {
	o.Addr = fmt.Sprintf("127.0.0.1:%d", port)
	c := redis.NewClient(&o)
	t.Cleanup(func() { c.Close() })
	return c
}

func smart(t testing.TB, port int, o redis.Options) *redis.Client {
	c := client(t, port, o)
	if !redis.Settled(c) {
		t.Fatal("no shards found")
	}
	return c
}

func is[T comparable](t testing.TB, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("got %v, not %v", got, want)
	}
}

func ok(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// arrived is how many connections there are to each shard's own address, by what the server says.
func arrived(t testing.TB, port int) (n [shards]int) {
	for i := range n { // (a shard lists its own)
		addr := fmt.Sprintf("127.0.0.1:%d", port+1+i)
		c := goredis.NewClient(&goredis.Options{Addr: addr})
		l, err := c.ClientList(ctx).Result()
		ok(t, err)
		c.Close()
		n[i] = len(regexp.MustCompile(fmt.Sprintf(` laddr=\S+:%d `, port+1+i)).FindAllString(l, -1)) - 1
	}
	return
}

func theSame(t *testing.T, c redis.UniversalClient) {
	ok(t, c.FlushDB(ctx).Err())
	is(t, c.Set(ctx, "a", 1, 0).Val(), "OK")
	is(t, c.Incr(ctx, "a").Val(), 2)
	_, err := c.Get(ctx, "none").Result()
	is(t, err, error(redis.Nil))
	is(t, c.HSet(ctx, "h", "x", 1, "y", 2).Val(), 2)
	is(t, c.HGetAll(ctx, "h").Val()["y"], "2")
	is(t, c.RPush(ctx, "l", 1, 2, 3).Val(), 3)
	is(t, c.BLPop(ctx, time.Second, "l").Val()[1], "1")
	is(t, c.ZAdd(ctx, "z", redis.Z{Score: 1, Member: "a"}, redis.Z{Score: 2, Member: "b"}).Val(), 2)
	is(t, c.ZRangeWithScores(ctx, "z", 0, -1).Val()[1], redis.Z{Score: 2, Member: "b"})
	ok(t, c.MSet(ctx, "{m}1", 1, "{m}2", 2).Err())
	is(t, fmt.Sprint(c.MGet(ctx, "{m}1", "{m}2", "{m}3").Val()), "[1 2 <nil>]")
	n := 0
	for it := c.Scan(ctx, 0, "{m}*", 0).Iterator(); it.Next(ctx); n++ {
	}
	is(t, n, 2)
	var get *redis.StringCmd
	_, err = c.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, "p", 1, 0)
		p.Incr(ctx, "p")
		get = p.Get(ctx, "p")
		return nil
	})
	ok(t, err)
	is(t, get.Val(), "2")
	ok(t, c.Watch(ctx, func(tx *redis.Tx) error {
		n, err := tx.Get(ctx, "p").Int()
		ok(t, err)
		_, err = tx.TxPipelined(ctx, func(p redis.Pipeliner) error { p.Set(ctx, "p", n+1, 0); return nil })
		return err
	}, "p"))
	is(t, c.Get(ctx, "p").Val(), "3")
	is(t, c.Watch(ctx, func(tx *redis.Tx) error {
		c.Set(ctx, "p", "another", 0)
		_, err := tx.TxPipelined(ctx, func(p redis.Pipeliner) error { p.Set(ctx, "p", 1, 0); return nil })
		return err
	}, "p"), error(redis.TxFailedErr))
	is(t, fmt.Sprint(redis.NewScript("return {KEYS[1], ARGV[1]}").Run(ctx, c, []string{"k"}, "v").Val()), "[k v]")
	if err := c.LPush(ctx, "a", 1).Err(); err == nil || !strings.HasPrefix(err.Error(), "WRONGTYPE") {
		t.Fatal(err)
	}
	s := c.Subscribe(ctx, "ch")
	defer s.Close()
	_, err = s.Receive(ctx)
	ok(t, err)
	is(t, c.Publish(ctx, "ch", "hi").Val(), 1)
	m, err := s.ReceiveMessage(ctx)
	ok(t, err)
	is(t, m.Payload, "hi")
}

func TestTheSameOnAnyServer(t *testing.T) {
	t.Run("ephemeral", func(t *testing.T) { theSame(t, dreadstest.Start(t).Client()) })
	t.Run("shards", func(t *testing.T) {
		_, port := sharded(t, 0)
		theSame(t, smart(t, port, redis.Options{}))
		theSame(t, smart(t, port, redis.Options{Protocol: 2}))
		u := redis.NewUniversalClient(&redis.UniversalOptions{Addrs: []string{fmt.Sprintf("127.0.0.1:%d", port)}})
		defer u.Close()
		is(t, redis.Settled(u.(*redis.Client)), true)
		theSame(t, u)
	})
	t.Run("url", func(t *testing.T) {
		if os.Getenv("REDIS_URL") == "" {
			t.Skip("no REDIS_URL")
		}
		o, err := redis.ParseURL(os.Getenv("REDIS_URL"))
		ok(t, err)
		c := redis.NewClient(o)
		defer c.Close()
		is(t, redis.Settled(c), false)
		theSame(t, c)
	})
}

// By the server's own logs, one of each shard.
func TestTheOwnerGetsIt(t *testing.T) {
	keys := []string{"{}a", "a{b", "a{b}{c}", "é", "{é}1", "x}{y}"}
	for i := range 200 {
		keys = append(keys, fmt.Sprintf("k%d", i), fmt.Sprintf("{t%d}%d", i%7, i))
	}
	s, port := sharded(t, 0, "--appendonly", "yes", "--appendfsync", "always")
	c := smart(t, port, redis.Options{})
	for i, k := range keys {
		if i%2 == 0 {
			ok(t, c.Set(ctx, k, "v:"+k+";", 0).Err())
		} else { // a key in bytes, a command in capitals
			ok(t, c.Do(ctx, "SET", []byte(k), "v:"+k+";").Err())
		}
	}
	is(t, arrived(t, port), [shards]int{1, 1, 1, 1})
	for _, k := range keys {
		is(t, c.Get(ctx, k).Val(), "v:"+k+";")
	}
	for i := range shards {
		name := "dreads.aof"
		if i > 0 {
			name = fmt.Sprintf("dreads.aof.%d", i)
		}
		log, err := os.ReadFile(filepath.Join(s.Dir, name))
		ok(t, err)
		for _, k := range keys {
			if bytes.Contains(log, []byte("v:"+k+";")) != (redis.ShardOf(k, shards) == i) {
				t.Errorf("shard %d and %q", i, k)
			}
		}
	}
}

// What is sent on a connection of one's own stays on it.
func TestConnStaysOne(t *testing.T) {
	_, port := sharded(t, 0)
	c := smart(t, port, redis.Options{})
	ok(t, c.Set(ctx, "k", "in 0", 0).Err())
	cn := c.Conn()
	defer cn.Close()
	ok(t, cn.Select(ctx, 5).Err())
	for i := range 20 {
		k := fmt.Sprint("k", i)
		ok(t, cn.Set(ctx, k, "in 5", 0).Err())
		is(t, cn.Get(ctx, k).Val(), "in 5")
		is(t, c.Exists(ctx, k).Val(), 0)
	}
	is(t, cn.Exists(ctx, "k").Val(), 0)
}

type counter struct{ n atomic.Int64 }

func (h *counter) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *counter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *counter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "get" || cmd.Name() == "dbsize" {
			h.n.Add(1)
		}
		return next(ctx, cmd)
	}
}

func TestHooksSeeAll(t *testing.T) {
	_, port := sharded(t, 0)
	for _, each := range []bool{false, true} {
		for _, first := range []bool{false, true} { // before the shards are known, and after
			c, h := client(t, port, redis.Options{}), &counter{}
			if !first {
				is(t, redis.Settled(c), true)
			}
			if each {
				redis.Each(c, func(c *redis.Client) { c.AddHook(h) })
			} else {
				c.AddHook(h)
			}
			is(t, redis.Settled(c), true)
			for i := range 50 {
				c.Get(ctx, fmt.Sprint("k", i))
			}
			c.DBSize(ctx)
			is(t, h.n.Load(), 51)
			want := [shards]int{}
			if each {
				want = [shards]int{1, 1, 1, 1}
			}
			is(t, arrived(t, port), want)
			c.Close()
			for i := range 20 { // the server is told a moment later
				if i > 0 {
					time.Sleep(10 * time.Millisecond)
				}
				is(t, c.Get(ctx, "k").Err(), redis.ErrClosed) // (the shards' connections go with it)
				if arrived(t, port) == [shards]int{} {
					break
				}
			}
			is(t, arrived(t, port), [shards]int{})
		}
	}
	c := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialerRetries: 1})
	h := &counter{}
	t.Setenv("DREADS_CLIENT_SMART", "0")
	plain := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialerRetries: 1})
	redis.Each(plain, func(c *redis.Client) { c.AddHook(h) })
	plain.Get(ctx, "k")
	is(t, h.n.Load(), 1)
	is(t, redis.HasRouter(plain), false)
	is(t, redis.HasRouter(c), true)
}

func TestManyAtOnce(t *testing.T) {
	_, port := sharded(t, 0)
	c := client(t, port, redis.Options{}) // (finds the shards on the way)
	var wg sync.WaitGroup
	for n := range 32 {
		wg.Go(func() {
			for i := range 300 {
				k := fmt.Sprintf("%d:%d", n, i)
				if err := c.Set(ctx, k, k, 0).Err(); err != nil {
					t.Error(err)
				}
				if v := c.Get(ctx, k).Val(); v != k {
					t.Errorf("%q is %q", k, v)
				}
			}
		})
	}
	wg.Wait()
	is(t, c.DBSize(ctx).Val(), 32*300)
	if n := arrived(t, port); n[0] == 0 || n[3] == 0 {
		t.Error("connections to the shards:", n)
	}
}

func TestPasswordAndACL(t *testing.T) {
	_, port := sharded(t, 0, "--requirepass", "secret")
	c := smart(t, port, redis.Options{Password: "secret"})
	ok(t, c.Set(ctx, "k", 1, 0).Err())
	ok(t, c.Do(ctx, "ACL", "SETUSER", "poor", "on", ">p", "~*", "+get", "+ping").Err())
	poor := client(t, port, redis.Options{Username: "poor", Password: "p"})
	is(t, redis.Settled(poor), false) // may not ask: without shards, and nobody notices
	is(t, poor.Get(ctx, "k").Val(), "1")
	is(t, client(t, port, redis.Options{}).Get(ctx, "k").Err().Error(), "NOAUTH Authentication required.")
}

func TestRestartedWithAndWithoutShards(t *testing.T) {
	s, port := sharded(t, 0)
	c := smart(t, port, redis.Options{})
	for i := range 20 {
		ok(t, c.Set(ctx, fmt.Sprint("k", i), i, 0).Err())
	}
	s.Close()
	s, _ = sharded(t, port) // the same, but none of the connections
	for i := range 20 {
		ok(t, c.Set(ctx, fmt.Sprint("k", i), i, 0).Err())
	}
	is(t, c.DBSize(ctx).Val(), 20)
	is(t, redis.Settled(c), true)
	s.Close()
	dreadstest.Start(t, "--port", fmt.Sprint(port))
	t0 := time.Now()
	for i := range 20 {
		ok(t, c.Set(ctx, fmt.Sprint("k", i), i, 0).Err())
	}
	t.Log("20 commands after the shards were gone:", time.Since(t0))
	is(t, c.DBSize(ctx).Val(), 20)
}

func TestTheServerOfTests(t *testing.T) {
	a, b := dreadstest.Start(t), dreadstest.Start(t, "--shards", "2")
	ca, cb := a.Client(), b.Client()
	defer ca.Close()
	defer cb.Close()
	ok(t, ca.Set(ctx, "k", 1, 0).Err())
	is(t, cb.Exists(ctx, "k").Val(), 0)
	ok(t, a.Flush())
	is(t, ca.DBSize(ctx).Val(), 0)
	a.Close()
	a.Close()
	if _, err := os.Stat(a.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Error("its directory is still there")
	}
	_, err := dreadstest.New("--aclfile", "x")
	if err == nil || !strings.Contains(err.Error(), "aclfile") {
		t.Error("it does not say why not:", err)
	}
	t.Setenv("DREADS_BIN", "/nonexistent")
	if _, err := dreadstest.New(); err == nil {
		t.Error("up without a program")
	}
}

func BenchmarkGet(b *testing.B) {
	_, port := sharded(b, 0)
	for _, smart := range []string{"0", "1"} {
		b.Run("smart="+smart, func(b *testing.B) {
			b.Setenv("DREADS_CLIENT_SMART", smart)
			c := client(b, port, redis.Options{})
			redis.Settled(c)
			b.ReportAllocs()
			b.SetParallelism(8)
			b.RunParallel(func(p *testing.PB) {
				for i := 0; p.Next(); i++ {
					c.Get(ctx, "key:"+fmt.Sprint(i%1000))
				}
			})
		})
	}
}
