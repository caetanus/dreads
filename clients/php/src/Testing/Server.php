<?php

declare(strict_types=1);

namespace Dreads\Testing;

/**
 * A real server for tests, in place of an imitation of one.
 *
 *     $server = new \Dreads\Testing\Server();
 *     $redis = $server->redis();
 *     $redis->set('k', 'v');
 *
 * It is there in some 10 ms and nobody else reaches it: no TCP port, only a unix socket in a directory of its
 * own, which goes with it. It ends with this process, however that ends.
 */
final class Server
{
    public readonly string $dir;
    /** Of its unix socket. */
    public readonly string $path;
    /** @var ?resource */
    private $process = null;
    /** @var array<int, resource> */
    private array $pipes = [];
    private int $owner;

    /**
     * An empty server, up when this returns. The options are its own: `new Server(['shards' => 4])`.
     *
     * @param array<string, scalar> $options
     */
    public function __construct(array $options = [], float $timeout = 10.0)
    {
        $this->owner = getmypid();
        // (short: the path of a unix socket has 107 bytes at most)
        $this->dir = sys_get_temp_dir() . '/dreads-' . bin2hex(random_bytes(6));
        mkdir($this->dir, 0700);
        $this->path = "$this->dir/s";
        try {
            $args = [self::binary()];
            $own = ['port' => 0, 'dir' => $this->dir, 'unixsocket' => $this->path, 'exit-with-stdin' => 'yes'];
            foreach ($options + $own as $k => $v) {
                array_push($args, '--' . strtr($k, '_', '-'), (string) $v);
            }
            // (DREADS_... in the environment are options too, and not meant for this one)
            $env = array_filter(getenv(), fn ($k) => !str_starts_with($k, 'DREADS_'), ARRAY_FILTER_USE_KEY);
            $log = ['file', "$this->dir/log", 'a'];
            $this->process = proc_open($args, [['pipe', 'r'], $log, $log], $this->pipes, null, $env) ?: null;
            register_shutdown_function($this->close(...));
            $this->wait($timeout);
        } catch (\Throwable $e) {
            $this->close();
            throw $e;
        }
    }

    public function __destruct()
    {
        $this->close();
    }

    /** The dreads to run: $DREADS_BIN, or the one in the PATH. */
    public static function binary(): string
    {
        if ($b = getenv('DREADS_BIN')) {
            return $b;
        }
        foreach (explode(PATH_SEPARATOR, getenv('PATH') ?: '') as $d) {
            if (is_file("$d/dreads") && is_executable("$d/dreads")) {
                return "$d/dreads";
            }
        }
        throw new \RuntimeException('no dreads: put it in the PATH, or its path in DREADS_BIN');
    }

    /** A new client to this server, of phpredis. */
    public function redis(): \Dreads\Redis
    {
        $r = new \Dreads\Redis();
        $r->connect($this->path);
        return $r;
    }

    /** A new client to this server, of Predis. */
    public function predis(mixed $options = null): \Dreads\Predis\Client
    {
        return new \Dreads\Predis\Client(['scheme' => 'unix', 'path' => $this->path], $options);
    }

    /** Empty again, scripts and functions too: cheaper than a new one for each test. */
    public function flush(): void
    {
        $this->send("FLUSHALL\r\nSCRIPT FLUSH\r\nFUNCTION FLUSH\r\n", 3);
    }

    /** What it has written so far. */
    public function log(): string
    {
        return (string) file_get_contents("$this->dir/log");
    }

    /** Nothing of it stays. */
    public function close(): void
    {
        if ($this->owner !== getmypid()) { // (in a fork it is not ours)
            return;
        }
        if ($this->process !== null) {
            proc_terminate($this->process, 9);
            fclose($this->pipes[0]);
            proc_close($this->process);
            $this->process = null;
        }
        if (is_dir($this->dir)) {
            array_map(unlink(...), glob("$this->dir/*"));
            rmdir($this->dir);
        }
    }

    private function wait(float $timeout): void
    {
        $by = microtime(true) + $timeout;
        while (!$this->send("PING\r\n", 1)) { // (whatever it says: with a password it is not PONG)
            if (!proc_get_status($this->process)['running'] || microtime(true) > $by) {
                throw new \RuntimeException("dreads did not come up:\n" . substr($this->log(), -2000));
            }
            usleep(1000);
        }
    }

    private function send(string $commands, int $answers): bool
    {
        $c = @stream_socket_client("unix://$this->path", $_, $_, 1.0);
        if (!$c) {
            return false;
        }
        fwrite($c, $commands);
        for ($ok = true; $ok && $answers--;) {
            $ok = fgets($c) !== false;
        }
        fclose($c);
        return $ok;
    }
}
