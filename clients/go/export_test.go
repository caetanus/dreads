package redis

import "time"

// Settled asks for the shards if it is time to and waits for the answer: whether there are any.
func Settled(c *Client) bool {
	h := routerOf(c)
	if h == nil {
		return false
	}
	if h.shards.Load() == nil {
		h.due.Store(time.Now().Add(again).UnixNano())
		h.ask()
	}
	return h.shards.Load() != nil
}

func HasRouter(c *Client) bool { return routerOf(c) != nil }

func ShardOf(key string, n int) int { return shardOf(slot(key), n) }
