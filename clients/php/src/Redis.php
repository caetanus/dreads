<?php

declare(strict_types=1);

namespace Dreads;

use Dreads\Client\Commands;
use Dreads\Client\Generator;
use Dreads\Client\OneKey;
use Dreads\Client\Topology;

// (OneKey.php is that of the version it names; for any other its like is made now)
if (!class_exists(OneKey::class, false)) {
    if (Generator::version() === '6.3.0') {
        require __DIR__ . '/Client/OneKey.php';
    } else {
        eval(Generator::code());
    }
}

/**
 * \Redis of phpredis, for dreads and for Redis alike. With a dreads that has a port for each shard, a connection
 * that has had a hundred commands sends those about one key straight to the shard that owns it.
 */
class Redis extends OneKey
{
    private int $dreadsCount = 0;
    /** After so many. null: never. */
    private ?int $dreadsWorth = null;
    private ?Topology $dreadsTopology = null;
    private int $dreadsVersion = -1;
    /** @var array<int, \Redis> */
    private array $dreadsShards = [];
    /** @var array<int, mixed> */
    private array $dreadsOptions = [];
    private ?string $dreadsError = null;

    public function __construct(?array $options = null)
    {
        parent::__construct($options);
        $this->dreadsReset();
    }

    /** Whether the shards are known, after asking for them if they are not. There is no need for it. */
    public function findShards(): bool
    {
        if ($this->dreadsWorth === null) {
            return false;
        }
        $this->dreadsCount = $this->dreadsWorth;
        return $this->dreadsFind();
    }

    protected function dreadsOf(string $key): ?\Redis
    {
        if ($this->dreadsWorth === null || $this->dreadsCount++ < $this->dreadsWorth) {
            return null;
        }
        if ($this->getMode() !== \Redis::ATOMIC || !$this->dreadsFind()) {
            return null;
        }
        $t = $this->dreadsTopology;
        if ($this->dreadsVersion !== $t->version) {
            $this->dreadsClose();
            $this->dreadsVersion = $t->version;
        }
        $i = $t->shard(isset($this->dreadsOptions[\Redis::OPT_PREFIX]) ? $this->_prefix($key) : $key);
        $c = $this->dreadsShards[$i] ??= $this->dreadsConnect(...$t->shards[$i]);
        if ($c === null) { // (nothing was sent: by the usual port)
            $t->lost($this->dreadsVersion);
        }
        return $c;
    }

    /** After a command to a shard, whatever came of it: what one asks this object for then. */
    protected function dreadsAfter(\Redis $c): void
    {
        if (($e = $c->getLastError()) !== null) {
            $this->dreadsError = $e;
            $c->clearLastError();
            parent::clearLastError();
        }
        if (!$c->isConnected()) {
            $this->dreadsTopology?->lost($this->dreadsVersion);
        }
    }

    private function dreadsFind(): bool
    {
        $host = $this->getHost();
        if ($host === false || $host === '' || $host[0] === '/' || str_contains($host, '://')) {
            return false;
        }
        $this->dreadsTopology ??= Topology::of($host, $this->getPort(), $this->getAuth());
        return $this->dreadsTopology->check($host, $this->getPort(), function (string $host, int $port): mixed {
            try {
                $c = new \Redis();
                $c->connect($host, $port, 1.0, null, 0, 1.0);
                if (($auth = $this->getAuth()) !== null) {
                    $c->auth($auth);
                }
                return $c->rawCommand('DREADS', 'SHARDS');
            } catch (\RedisException $e) {
                return $c->isConnected() ? false : null;
            }
        });
    }

    private function dreadsConnect(string $host, int $port): ?\Redis
    {
        $id = $this->getPersistentID();
        $args = [$host, $port, $this->getTimeout() ?: 1.0, $id, 0, $this->getReadTimeout() ?: 0.0];
        try {
            $c = new \Redis();
            $id === null ? $c->connect(...$args) : $c->pconnect(...$args);
            if (($auth = $this->getAuth()) !== null) {
                $c->auth($auth);
            }
            if ($this->getDBNum() !== 0 && !$c->select($this->getDBNum())) {
                return null;
            }
            foreach ($this->dreadsOptions as $option => $value) {
                $c->setOption($option, $value);
            }
            return $c;
        } catch (\RedisException) {
            return null;
        }
    }

    private function dreadsClose(): void
    {
        foreach ($this->dreadsShards as $c) {
            try {
                $c?->close();
            } catch (\RedisException) {
            }
        }
        $this->dreadsShards = [];
    }

    /** For another server, or as someone else. */
    private function dreadsReset(): void
    {
        $this->dreadsClose();
        $this->dreadsTopology = null;
        $this->dreadsCount = 0;
        $this->dreadsWorth = Topology::worth();
    }

    public function connect(
        string $host,
        int $port = 6379,
        float $timeout = 0,
        ?string $persistent_id = null,
        int $retry_interval = 0,
        float $read_timeout = 0,
        ?array $context = null,
    ): bool {
        $this->dreadsReset();
        return parent::connect(...\func_get_args());
    }

    public function open(
        string $host,
        int $port = 6379,
        float $timeout = 0,
        ?string $persistent_id = null,
        int $retry_interval = 0,
        float $read_timeout = 0,
        ?array $context = null,
    ): bool {
        return $this->connect(...\func_get_args());
    }

    public function pconnect(
        string $host,
        int $port = 6379,
        float $timeout = 0,
        ?string $persistent_id = null,
        int $retry_interval = 0,
        float $read_timeout = 0,
        ?array $context = null,
    ): bool {
        $this->dreadsReset();
        return parent::pconnect(...\func_get_args());
    }

    public function popen(
        string $host,
        int $port = 6379,
        float $timeout = 0,
        ?string $persistent_id = null,
        int $retry_interval = 0,
        float $read_timeout = 0,
        ?array $context = null,
    ): bool {
        return $this->pconnect(...\func_get_args());
    }

    public function close(): bool
    {
        $this->dreadsClose();
        return parent::close();
    }

    public function auth(mixed $credentials): \Redis|bool
    {
        $this->dreadsReset();
        return parent::auth($credentials);
    }

    public function select(int $db): \Redis|bool
    {
        if ($this->getMode() !== \Redis::ATOMIC) {
            $this->dreadsWorth = null; // (whether it comes to it is not known here)
        }
        $this->dreadsClose(); // those to come are in that one
        return parent::select($db);
    }

    public function setOption(int $option, mixed $value): bool
    {
        if (!parent::setOption($option, $value)) {
            return false;
        }
        $this->dreadsOptions[$option] = $value;
        foreach ($this->dreadsShards as $c) {
            $c?->setOption($option, $value);
        }
        return true;
    }

    public function getLastError(): ?string
    {
        return parent::getLastError() ?? $this->dreadsError;
    }

    public function clearLastError(): bool
    {
        $this->dreadsError = null;
        return parent::clearLastError();
    }

    public function rawCommand(string $command, mixed ...$args): mixed
    {
        if (Commands::state($command, $args[0] ?? null)) {
            $this->dreadsWorth = null; // from now on all goes by this one connection
        }
        return parent::rawCommand($command, ...$args);
    }

    public function client(string $opt, mixed ...$args): mixed
    {
        if (Commands::state('CLIENT', $opt)) {
            $this->dreadsWorth = null;
        }
        return parent::client($opt, ...$args);
    }
}
