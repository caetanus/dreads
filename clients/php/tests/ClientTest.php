<?php

// DREADS_BIN: the server. REDIS_URL: a Redis (or other) to try the same on; its database is emptied.

declare(strict_types=1);

namespace Dreads\Tests;

use Dreads\Predis\Client as Predis;
use Dreads\Redis;
use Dreads\Testing\Server;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class ClientTest extends TestCase
{
    private const SHARDS = 4;
    private static int $next = 0;

    protected function setUp(): void
    {
        putenv('DREADS_CLIENT_SMART=1'); // at once, not after a hundred commands
    }

    /** `$n` in a row, below those that the system gives out by itself. Others each time. */
    private static function freePorts(int $n): int
    {
        self::$next = self::$next ?: 24000 + getmypid() % 4000;
        for (;; self::$next += $n) {
            $held = [];
            for ($i = 0; $i < $n; $i++) {
                $held[] = @stream_socket_server('tcp://127.0.0.1:' . (self::$next + $i));
            }
            if (!in_array(false, $held, true)) {
                return (self::$next += $n) - $n;
            }
        }
    }

    /** @return array{Server, int} */
    private static function sharded(array $more = [], ?int $port = null): array
    {
        $port ??= self::freePorts(self::SHARDS + 1);
        $s = new Server(['port' => $port, 'shards' => self::SHARDS, 'shard-port-base' => $port + 1] + $more);
        for ($i = 0; $i < self::SHARDS; $i++) { // the first answers a moment before the last is there
            while (!@fsockopen('127.0.0.1', $port + 1 + $i)) {
                usleep(1000);
            }
        }
        return [$s, $port];
    }

    private static function client(string $kind, int $port, array $o = []): Redis|Predis
    {
        if ($kind === 'predis') {
            return new Predis(['host' => '127.0.0.1', 'port' => $port] + $o);
        }
        $r = new Redis();
        $r->connect('127.0.0.1', $port);
        if (isset($o['password'])) {
            $r->auth([$o['username'] ?? 'default', $o['password']]);
        }
        if (isset($o['database'])) {
            $r->select($o['database']);
        }
        return $r;
    }

    private static function smart(string $kind, int $port, array $o = []): Redis|Predis
    {
        $r = self::client($kind, $port, $o);
        self::assertTrue($r->findShards());
        return $r;
    }

    public static function kinds(): array
    {
        return ['phpredis' => ['phpredis'], 'predis' => ['predis']];
    }

    /** How many connections there are to each shard's own address, by what the server says. */
    private static function arrived(int $port, ?string $password = null): array
    {
        return array_map(function ($p) use ($password) { // (a shard lists its own)
            $r = new \Redis();
            $r->connect('127.0.0.1', $p);
            $password === null || $r->auth($password);
            return preg_match_all("/ laddr=\\S+:$p /", $r->rawCommand('CLIENT', 'LIST')) - 1;
        }, range($port + 1, $port + self::SHARDS));
    }

    /** What phpredis answers, in order: the same for a \Redis and for this one. */
    private static function answers(\Redis $r): array
    {
        $r->flushDB();
        $a = [$r->set('a', 1), $r->incr('a'), $r->get('a'), $r->get('none'), $r->set('a', 3, ['nx']), $r->set('n', 1, ['ex' => 9, 'nx'])];
        array_push($a, $r->hSet('h', 'x', '1'), $r->hMSet('h', ['y' => 2]), $r->hGetAll('h'), $r->hMGet('h', ['x', 'q']), $r->hIncrByFloat('h', 'x', 1.5));
        array_push($a, $r->rPush('l', 1, 2, 3), $r->blPop(['l'], 1), $r->lRange('l', 0, -1), $r->lPop('l', 2), $r->lPop('l'));
        array_push($a, $r->zAdd('z', 1, 'a', 2, 'b'), $r->zRange('z', 0, -1, true), $r->zScore('z', 'b'), $r->zRangeByScore('z', '1', '2', ['withscores' => true]));
        $r->sAdd('s', 'm');
        array_push($a, $r->sPop('s'), $r->sPop('s', 0), $r->sPop('s'));
        $r->sAdd('s', ...range(1, 50));
        for ($it = null, $all = []; $x = $r->sScan('s', $it, '*', 100);) {
            $all = [...$all, ...$x];
        }
        sort($all);
        array_push($a, $all, $it, $r->type('s'), $r->ttl('s'), $r->expire('s', 100), $r->pttl('none'));
        array_push($a, $r->mSet(['{m}1' => 1, '{m}2' => 2]), $r->mGet(['{m}1', '{m}2', '{m}3']));
        array_push($a, $r->multi()->set('p', 1)->incr('p')->get('p')->exec(), $r->pipeline()->get('p')->get('a')->exec());
        $r->watch('p');
        array_push($a, $r->get('p'), $r->multi()->incr('p')->exec(), $r->get('p'));
        array_push($a, $r->eval('return {KEYS[1], ARGV[1]}', ['k', 'v'], 1), $r->rawCommand('GET', 'a'));
        array_push($a, $r->getLastError(), $r->lPush('a', 1), $r->getLastError(), $r->get('a'), $r->getLastError());
        array_push($a, $r->eval('return redis.error_reply("mine")'), $r->getLastError(), $r->clearLastError(), $r->getLastError());
        $r->setOption(\Redis::OPT_SERIALIZER, \Redis::SERIALIZER_PHP);
        $r->setOption(\Redis::OPT_PREFIX, 'pre:');
        array_push($a, $r->set('o', ['x' => [1, 2]]), $r->get('o'), $r->hSet('oh', 'f', [1]), $r->hGetAll('oh'), $r->exists('o'));
        $r->setOption(\Redis::OPT_SERIALIZER, \Redis::SERIALIZER_NONE);
        $r->setOption(\Redis::OPT_PREFIX, '');
        array_push($a, $r->get('pre:o'), $r->xAdd('x', '1-1', ['f' => 'v']), $r->xRange('x', '-', '+'), $r->xLen('x'));
        array_push($a, $r->set('bin', "\xff\0é"), $r->get('bin'), $r->geoadd('g', 1.0, 2.0, 'here'), $r->incrByFloat('f', 1.5));
        return $a;
    }

    private static function predisAnswers(\Predis\Client $r): array
    {
        $r->flushdb();
        $a = [(string) $r->set('a', 1), $r->incr('a'), $r->get('a'), $r->get('none'), $r->set('a', 3, 'NX')];
        array_push($a, $r->hset('h', 'x', 1, 'y', 2), $r->hgetall('h'), $r->rpush('l', [1, 2, 3]), $r->blpop(['l'], 1));
        array_push($a, $r->zadd('z', ['a' => 1, 'b' => 2]), $r->zrange('z', 0, -1, ['withscores' => true]), (string) $r->type('z'));
        array_push($a, $r->mset(['{m}1' => 1, '{m}2' => 2])->getPayload(), $r->mget('{m}1', '{m}2', '{m}3'));
        $tx = $r->transaction(['cas' => true, 'watch' => 'p'], function ($t) {
            $n = $t->get('p');
            $t->multi();
            $t->set('p', $n + 1);
            $t->get('p');
        });
        array_push($a, $tx[1], $r->pipeline(fn ($p) => $p->get('p') && $p->get('a')));
        array_push($a, $r->eval('return {KEYS[1], ARGV[1]}', 1, 'k', 'v'), $r->executeRaw(['GET', 'a']));
        try {
            $r->lpush('a', [1]);
        } catch (\Predis\Response\ServerException $e) {
            $a[] = $e->getErrorType();
        }
        return $a;
    }

    public function testTheSameOnAnyServer(): void
    {
        $s = new Server();
        $plain = new \Redis();
        $plain->connect($s->path);
        $want = self::answers($plain);
        $wantPredis = self::predisAnswers(new \Predis\Client(['scheme' => 'unix', 'path' => $s->path]));
        self::assertSame($want, self::answers($s->redis()));
        self::assertSame($wantPredis, self::predisAnswers($s->predis()));
        [$sharded, $port] = self::sharded();
        self::assertSame($want, self::answers($r = self::smart('phpredis', $port)));
        self::assertSame($wantPredis, self::predisAnswers($p = self::smart('predis', $port)));
        self::assertGreaterThan(0, min(self::arrived($port)));
        if ($url = getenv('REDIS_URL')) {
            $u = parse_url($url);
            foreach (['phpredis' => $want, 'predis' => $wantPredis] as $kind => $w) {
                $r = self::client($kind, $u['port'], ['database' => (int) trim($u['path'] ?? '0', '/')]);
                self::assertFalse($r->findShards());
                self::assertSame($w, $kind === 'predis' ? self::predisAnswers($r) : self::answers($r));
            }
        }
    }

    /** By the server's own logs, one of each shard. */
    #[DataProvider('kinds')]
    public function testTheOwnerGetsIt(string $kind): void
    {
        $keys = ['{}a', 'a{b', 'a{b}{c}', 'é', '{é}1', 'x}{y}'];
        for ($i = 0; $i < 200; $i++) {
            array_push($keys, "k$i", sprintf('{t%d}%d', $i % 7, $i));
        }
        [$s, $port] = self::sharded(['appendonly' => 'yes', 'appendfsync' => 'always']);
        $r = self::smart($kind, $port);
        foreach ($keys as $k) {
            $r->set($k, "v:$k;");
        }
        self::assertSame([1, 1, 1, 1], self::arrived($port));
        $logs = array_map(fn ($i) => file_get_contents("$s->dir/dreads.aof" . ($i ? ".$i" : '')), range(0, 3));
        $t = (new \ReflectionProperty($r::class, 'dreadsTopology'))->getValue($r);
        foreach ($keys as $k) {
            self::assertSame("v:$k;", $r->get($k));
            self::assertSame([$t->shard($k)], array_keys(array_filter($logs, fn ($l) => str_contains($l, "v:$k;"))), $k);
        }
        $kind === 'predis' ? $r->disconnect() : $r->close();
        for ($i = 0; $i < 50 && array_sum(self::arrived($port)); $i++) {
            usleep(10000); // the server is told a moment later
        }
        self::assertSame([0, 0, 0, 0], self::arrived($port));
    }

    /** The server would find the owner all the same, so it is asked here where a command went. */
    #[DataProvider('kinds')]
    public function testThePrefixIsPartOfTheKey(string $kind): void
    {
        [$s, $port] = self::sharded();
        for ($i = 0; $i < 8; $i++) {
            if ($kind === 'predis') {
                $r = new Predis(['host' => '127.0.0.1', 'port' => $port], ['prefix' => "p$i:"]);
            } else {
                $r = self::client($kind, $port);
                $r->setOption(\Redis::OPT_PREFIX, "p$i:");
            }
            self::assertTrue($r->findShards());
            $r->set('k', 1);
            $t = (new \ReflectionProperty($r::class, 'dreadsTopology'))->getValue($r);
            $used = (new \ReflectionProperty($r::class, 'dreadsShards'))->getValue($r);
            self::assertSame([$t->shard("p$i:k")], array_keys($used));
        }
    }

    /** What changes a connection holds for all that comes after. */
    #[DataProvider('kinds')]
    public function testOneConnectionStaysOne(string $kind): void
    {
        [$s, $port] = self::sharded();
        $plain = self::smart($kind, $port);
        $plain->set('k1', 'in 0');
        $raw = fn ($r) => $kind === 'predis' ? $r->executeRaw(['SELECT', '5']) : $r->rawCommand('SELECT', '5');
        $pipe = fn ($r) => $kind === 'predis' ? $r->select(5) : $r->pipeline()->select(5)->exec();
        foreach ([fn ($r) => $r->select(5), $raw, $pipe] as $n => $select) {
            if ($kind === 'predis' && $n === 1) {
                continue; // (executeRaw goes past the client: there it is as wrong to use as with Predis itself)
            }
            $r = self::smart($kind, $port);
            $select($r);
            self::assertFalse((bool) $r->get('k1'));
            for ($i = 0; $i < 20; $i++) {
                $r->set("in5:$n:$i", 5);
                self::assertSame(0, $plain->exists("in5:$n:$i"));
            }
        }
        $r = self::smart($kind, $port, ['database' => 5]);
        self::assertSame('5', $r->get('in5:0:0'));
    }

    #[DataProvider('kinds')]
    public function testOnlyWhereItIsWorthIt(string $kind): void
    {
        putenv('DREADS_CLIENT_SMART');
        [$s, $port] = self::sharded();
        $r = self::client($kind, $port);
        for ($i = 0; $i < 100; $i++) {
            $r->get("k$i");
        }
        self::assertSame([0, 0, 0, 0], self::arrived($port));
        for ($i = 0; $i < 50; $i++) {
            $r->get("k$i");
        }
        self::assertSame([1, 1, 1, 1], self::arrived($port));
        putenv('DREADS_CLIENT_SMART=0');
        self::assertFalse(self::client($kind, $port)->findShards());
    }

    #[DataProvider('kinds')]
    public function testPasswordAndAcl(string $kind): void
    {
        [$s, $port] = self::sharded(['requirepass' => 'secret']);
        $r = self::smart($kind, $port, ['password' => 'secret']);
        for ($i = 0; $i < 20; $i++) {
            $r->set("k$i", 1);
        }
        self::assertGreaterThan(0, min(self::arrived($port, 'secret')));
        $acl = ['SETUSER', 'poor', 'on', '>p', '~*', '+get', '+ping'];
        $kind === 'predis' ? $r->executeRaw(['ACL', ...$acl]) : $r->rawCommand('ACL', ...$acl);
        $poor = self::client($kind, $port, ['username' => 'poor', 'password' => 'p']);
        self::assertFalse($poor->findShards()); // may not ask: without shards, and nobody notices
        self::assertSame('1', $poor->get('k1'));
    }

    #[DataProvider('kinds')]
    public function testRestartedWithAndWithoutShards(string $kind): void
    {
        [$s, $port] = self::sharded();
        $r = self::smart($kind, $port);
        $set = function () use ($r) {
            for ($i = $errors = 0; $i < 20; $i++) {
                try {
                    $r->set("k$i", $i);
                } catch (\RedisException | \Predis\PredisException) {
                    $errors++;
                }
            }
            return $errors;
        };
        self::assertSame(0, $set());
        $s->close();
        [$s] = self::sharded([], $port); // the same, but none of the connections
        self::assertLessThanOrEqual(1, $set());
        self::assertTrue($r->findShards());
        $s->close();
        $s = new Server(['port' => $port]);
        $t = microtime(true);
        self::assertLessThanOrEqual(1, $set());
        self::assertLessThan(1.0, microtime(true) - $t);
        self::assertFalse($r->findShards());
        self::assertGreaterThanOrEqual(19, $r->dbsize());
    }

    #[DataProvider('kinds')]
    public function testFork(string $kind): void
    {
        [$s, $port] = self::sharded();
        self::smart($kind, $port)->set('k', 1);
        $pid = pcntl_fork();
        $r = self::smart($kind, $port);
        for ($i = 0; $i < 50; $i++) {
            $r->set($k = (int) $pid . ":$i", $k);
            if ($r->get($k) !== $k) {
                break;
            }
        }
        if ($pid === 0) {
            posix_kill(getmypid(), $i === 50 ? SIGKILL : SIGTERM); // (nothing of PHPUnit is to run here)
        }
        pcntl_waitpid($pid, $status);
        self::assertSame([50, SIGKILL], [$i, pcntl_wtermsig($status)]);
    }

    public function testGeneratedIsUpToDate(): void
    {
        $file = file_get_contents(__DIR__ . '/../src/Client/OneKey.php');
        if (!str_contains($file, 'phpredis ' . phpversion('redis') . '.')) {
            self::markTestSkipped('made from another version');
        }
        self::assertStringEndsWith(\Dreads\Client\Generator::code(), $file);
    }

    public function testTheServerOfTests(): void
    {
        [$a, $b] = [new Server(), new Server(['shards' => 2])];
        $a->redis()->set('k', 1);
        self::assertSame(0, $b->redis()->exists('k'));
        self::assertSame('1', $a->predis()->get('k'));
        $a->flush();
        self::assertSame(0, $a->redis()->dbSize());
        $a->close();
        $a->close();
        self::assertDirectoryDoesNotExist($a->dir);
        $this->expectExceptionMessageMatches('/aclfile/');
        new Server(['aclfile' => 'x']);
    }
}
