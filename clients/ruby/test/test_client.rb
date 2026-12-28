# frozen_string_literal: true

# DREADS_BIN: the server. REDIS_URL: a Redis (or other) to try the same on; its database is emptied.

require "minitest/autorun"
require "dreads-client"
require "dreads_client/testing"

class ClientTest < Minitest::Test
  SHARDS = 4
  Server = DreadsClient::Testing::Server

  @@next = 24_000 + Process.pid % 4000

  # `n` in a row, below those that the system gives out by itself. Others each time: what is known of a server
  # is known by its address.
  def free_ports(n)
    @@next.step(32_000, n) do |base|
      @@next = base + n
      held = n.times.map { |i| TCPServer.new("127.0.0.1", base + i) }
      held.each(&:close)
      return base
    rescue Errno::EADDRINUSE
      next
    end
  end

  def sharded(port: free_ports(SHARDS + 1), **more)
    Server.open(port: port, shards: SHARDS, shard_port_base: port + 1, **more) do |s|
      SHARDS.times do |i| # the first answers a moment before the last is there
        TCPSocket.new("127.0.0.1", port + 1 + i).close
      rescue Errno::ECONNREFUSED
        sleep 0.001
        retry
      end
      yield port, s
    end
  end

  def topology(redis)
    redis._client.instance_variable_get(:@dreads_smart).send(:dreads_topology, redis._client.config)
  end

  def smart(port, **more)
    r = Redis.new(host: "127.0.0.1", port: port, **more)
    r.get("k") # (makes it look for the shards)
    assert topology(r).settled?
    r
  end

  # How many connections there are to each shard's own address, by what the server says.
  def arrived(port)
    Array.new(SHARDS) do |i| # (a shard lists its own)
      c = RedisClient.new(host: "127.0.0.1", port: port + 1 + i, custom: { dreads_client: :plain })
      l = c.call("CLIENT", "LIST")
      c.close
      l.scan(/ laddr=\S+:#{port + 1 + i} /).size - 1
    end
  end

  def the_same(r)
    r.flushdb
    assert_equal ["OK", 2, "2", nil], [r.set("a", 1), r.incr("a"), r.get("a"), r.get("none")]
    assert_equal [2, { "x" => "1", "y" => "2" }], [r.hset("h", "x", 1, "y", 2), r.hgetall("h")]
    assert_equal [3, %w[l 1]], [r.rpush("l", [1, 2, 3]), r.blpop("l", timeout: 1)]
    assert_equal [2, [["a", 1.0], ["b", 2.0]]], [r.zadd("z", [[1, "a"], [2, "b"]]), r.zrange("z", 0, -1, with_scores: true)]
    assert_equal [1.5, true, false], [r.incrbyfloat("f", 1.5), r.expire("f", 9), r.expire("none", 9)]
    r.mset("{m}1", 1, "{m}2", 2)
    assert_equal ["1", "2", nil], r.mget("{m}1", "{m}2", "{m}3")
    assert_equal %w[{m}1 {m}2], r.scan_each(match: "{m}*").to_a.sort
    assert_equal ["OK", 2, "2"], r.multi { |m| m.set("p", 1); m.incr("p"); m.get("p") }
    assert_equal %w[2 2], r.pipelined { |m| m.get("p"); m.get("a") }
    done = r.watch("p") { n = r.get("p").to_i; r.multi { |m| m.set("p", n + 1) } }
    assert_equal [["OK"], "3"], [done, r.get("p")]
    assert_equal %w[k v], r.eval("return {KEYS[1], ARGV[1]}", keys: ["k"], argv: ["v"])
    assert_raises(Redis::CommandError) { r.lpush("a", 1) }
    r.set("bin", "\xff\x00é".b)
    assert_equal "\xff\x00é".b, r.get("bin").b
    other = r.dup
    got = nil
    r.subscribe("ch") do |on|
      on.subscribe { other.publish("ch", "hi") }
      on.message { |_, m| got = m; r.unsubscribe }
    end
    assert_equal "hi", got
    other.close
  end

  def test_the_same_on_any_server
    Server.open do |s|
      the_same(s.client)
      the_same(Redis.new(url: s.url))
    end
    sharded do |port|
      the_same(smart(port))
      the_same(smart(port, protocol: 2))
    end
    the_same(Redis.new(url: ENV["REDIS_URL"])) if ENV["REDIS_URL"]
  end

  # By the server's own logs, one of each shard.
  def test_the_owner_gets_it
    keys = %w[{}a a{b a{b}{c} é {é}1 x}{y}] + Array.new(200) { |i| ["k#{i}", "{t#{i % 7}}#{i}"] }.flatten
    sharded(appendonly: "yes", appendfsync: "always") do |port, s|
      r = smart(port)
      keys.each_with_index { |k, i| i.even? ? r.set(k, "v:#{k};") : r.call("SeT", k, "v:#{k};") }
      assert_equal [1] * SHARDS, arrived(port)
      keys.each { |k| assert_equal "v:#{k};", r.get(k) }
      logs = Array.new(SHARDS) { |i| File.binread(File.join(s.dir, i.zero? ? "dreads.aof" : "dreads.aof.#{i}")) }
      keys.each do |k|
        owner = logs.map { |l| l.include?("v:#{k};".b) }.index(true)
        assert_equal owner, DreadsClient.shard(k, SHARDS), k
      end
      r.close
      50.times { arrived(port).sum.zero? ? break : sleep(0.01) } # the server is told a moment later
      assert_equal [0] * SHARDS, arrived(port)
      assert_equal "v:é;", r.get("é") # (as with redis: it connects again)
    end
  end

  # What changes a connection holds for all that comes after.
  def test_one_connection_stays_one
    sharded do |port|
      plain = smart(port)
      plain.set("k1", "in 0")
      [->(r) { r.select(5) }, ->(r) { r.pipelined { |p| p.call("select", 5) } }].each do |f|
        r = smart(port)
        f.call(r)
        assert_nil r.get("k1")
        20.times do |i|
          r.set("in5:#{i}", 5)
          refute plain.exists?("in5:#{i}")
        end
      end
      r = smart(port, db: 5) # and that of the options is the shards' too
      20.times { |i| assert_equal "5", r.get("in5:#{i}") }
      assert_operator arrived(port).min, :>, 0
    end
  end

  module Seen
    def self.all = @all ||= []

    def call(command, config)
      Seen.all << command[0] if config.custom[:seen]
      super
    end
  end

  def test_middlewares_of_others_see_all
    RedisClient.register(Seen)
    sharded do |port|
      r = smart(port, custom: { seen: true })
      Seen.all.clear
      20.times { |i| r.get("k#{i}") }
      assert_equal ["get"] * 20, Seen.all
      assert_operator arrived(port).sum, :>=, SHARDS
    end
  end

  def test_many_at_once
    sharded do |port|
      shared = Redis.new(host: "127.0.0.1", port: port) # (finds the shards on the way)
      Array.new(12) do |n|
        Thread.new do
          mine = n.even? ? shared : Redis.new(host: "127.0.0.1", port: port)
          100.times do |i|
            k = "#{n}:#{i}"
            mine.set(k, k)
            assert_equal k, mine.get(k)
          end
        end
      end.each(&:join)
      assert_equal 1200, shared.dbsize
      assert_operator arrived(port).min, :>, 0
    end
  end

  def test_password_and_acl
    sharded(requirepass: "secret") do |port|
      r = smart(port, password: "secret")
      r.set("k", 1)
      r.call("ACL", "SETUSER", "poor", "on", ">p", "~*", "+get", "+ping")
      poor = Redis.new(host: "127.0.0.1", port: port, username: "poor", password: "p")
      assert_equal "1", poor.get("k")
      refute topology(poor).settled? # may not ask: without shards, and nobody notices
      assert_equal "1", poor.get("k")
      assert_raises(Redis::CommandError) { Redis.new(host: "127.0.0.1", port: port).get("k") }
    end
  end

  def test_restarted_with_and_without_shards
    r = nil
    port = sharded { |port,| r = smart(port); 20.times { |i| r.set("k#{i}", i) }; port }
    sharded(port: port) do # the same, but none of the connections
      20.times { |i| assert_equal "OK", r.set("k#{i}", i) }
      assert topology(r).settled?
    end
    Server.open(port: port) do
      20.times { |i| assert_equal "OK", r.set("k#{i}", i) }
      refute topology(r).settled?
      assert_equal 20, r.dbsize
    end
  end

  def test_fork
    sharded do |port|
      r = smart(port)
      r.set("f", 1)
      work = lambda do |who|
        50.times { |i| k = "#{who}:#{i}"; r.set(k, k); r.get(k) == k or exit!(1) }
      end
      pid = fork { work.call("child"); exit!(0) }
      work.call("parent")
      assert_predicate Process.wait2(pid)[1], :success?
    end
  end

  def test_switched_off
    ENV["DREADS_CLIENT_SMART"] = "0"
    sharded do |port|
      r = Redis.new(host: "127.0.0.1", port: port)
      r.get("k")
      assert_equal false, topology(r)
    end
  ensure
    ENV.delete("DREADS_CLIENT_SMART")
  end

  def test_the_server_of_tests
    a, b = Server.new, Server.new(shards: 2)
    a.client.set("k", 1)
    refute b.client.exists?("k")
    a.flush
    assert_equal 0, a.client.dbsize
    2.times { a.close }
    refute_path_exists a.dir
    b.close
    e = assert_raises(RuntimeError) { Server.new(aclfile: "x") }
    assert_match(/aclfile/, e.message)
  end
end
