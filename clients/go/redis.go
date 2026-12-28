// Package redis is go-redis for dreads and for Redis alike: the same names, the same types.
//
//	import redis "github.com/caetanus/dreads/clients/go" // was: "github.com/redis/go-redis/v9"
//
// Everything here is an alias of what go-redis has, so whatever takes a *redis.Client takes this one. With a
// dreads that has a port for each shard (--shards N --shard-port-base PORT), the client sends a command
// about one key straight to the shard that owns it. The rest (several keys, pipelines, transactions, Watch,
// Conn, pub/sub) goes by the usual port, where dreads finds the owner itself. (Keys of several shards in one
// command are CROSSSLOT there, as in Redis Cluster: {tags} keep them together.) With a Redis, a unix socket,
// TLS, client side caching or DREADS_CLIENT_SMART=0, it is go-redis and no more.
//
// Package dreadstest has a real server for unit tests.
package redis

import (
	"os"

	r "github.com/redis/go-redis/v9"
)

// NewClient returns a client to the server specified by Options.
func NewClient(opt *Options) *Client {
	o := *opt // (go-redis fills in its own)
	c := r.NewClient(opt)
	smarten(c, &o)
	return c
}

// NewUniversalClient returns a new multi client: see the one of go-redis for which.
func NewUniversalClient(opts *UniversalOptions) UniversalClient {
	u := r.NewUniversalClient(opts)
	if c, ok := u.(*Client); ok && opts.MasterName == "" {
		smarten(c, opts.Simple())
	}
	return u
}

// Each calls f for the client and for the client of every shard, those to come too. It is the way to add a
// hook (tracing, metrics):
//
//	redis.Each(rdb, func(c *redis.Client) { redisotel.InstrumentTracing(c) })
//
// With hooks added to the client alone all commands go by it, so that the hooks see them all.
func Each(c *Client, f func(*Client)) {
	if h := routerOf(c); h != nil {
		h.each(c, f)
		return
	}
	f(c)
}

func smarten(c *Client, o *Options) {
	if (o.Network != "" && o.Network != "tcp") || o.TLSConfig != nil || os.Getenv("DREADS_CLIENT_SMART") == "0" ||
		o.ClientSideCache != nil || o.ClientSideCacheConfig != nil {
		return
	}
	if o.Addr == "" {
		o.Addr = "localhost:6379"
	}
	newRouter(c, o)
}
