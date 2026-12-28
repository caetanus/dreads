<?php

declare(strict_types=1);

namespace Dreads\Client;

/**
 * What is known of the server at one address, for as long as the process lives. Where anything is not as
 * expected there are no shards, and a client goes on without them.
 */
final class Topology
{
    private const SLOTS = 16384;
    /** Seconds until a server that has no shards to offer is asked again. */
    private const AGAIN = 60.0;
    /** Until one that was not there is. */
    private const SOON = 1.0;
    /** A connection is worth one more to each shard from this many commands on: a page is not. */
    private const WORTH = 100;

    /** @var array<string, self> */
    private static array $known = [];
    /** @var int[] */
    private static array $crc = [];

    /** @var list<array{string, int}> the address of each; none known: empty */
    public array $shards = [];
    /** Changes with them. */
    public int $version = 0;
    private float $due = 0.0;

    private function __construct()
    {
        if (!self::$crc) {
            for ($i = 0; $i < 256; $i++) {
                for ($c = $i << 8, $bit = 0; $bit < 8; $bit++) {
                    $c = $c & 0x8000 ? ($c << 1 ^ 0x1021) & 0xffff : $c << 1;
                }
                self::$crc[$i] = $c;
            }
        }
    }

    public static function of(string $host, int $port, mixed $auth): self
    {
        return self::$known[serialize([getmypid(), $host, $port, $auth])] ??= new self();
    }

    /** After how many commands a connection looks for shards. null: never. */
    public static function worth(): ?int
    {
        return match (getenv('DREADS_CLIENT_SMART')) {
            '0' => null,
            '1' => 0,
            default => self::WORTH,
        };
    }

    public static function slot(string $key): int
    {
        $a = strpos($key, '{');
        if ($a !== false && ($b = strpos($key, '}', $a + 1)) !== false && $b > $a + 1) {
            $key = substr($key, $a + 1, $b - $a - 1);
        }
        $crc = 0;
        for ($i = 0, $n = strlen($key); $i < $n; $i++) {
            $crc = ($crc << 8 & 0xffff) ^ self::$crc[$crc >> 8 ^ ord($key[$i])];
        }
        return $crc % self::SLOTS;
    }

    /** Which of the shards owns the key. */
    public function shard(string $key): int
    {
        $n = count($this->shards);
        return min(intdiv(self::slot($key), intdiv(self::SLOTS, $n)), $n - 1);
    }

    /**
     * Whether there are any, after asking if it is time to.
     *
     * @param callable(string, int): mixed $ask what the server there says to DREADS SHARDS; null: it is not there
     */
    public function check(string $host, int $port, callable $ask): bool
    {
        if ($this->shards) {
            return true;
        }
        $now = hrtime(true) / 1e9;
        if ($now < $this->due) {
            return false;
        }
        $this->due = $now + self::AGAIN;
        $a = $ask($host, $port);
        if (($id = self::told($a, 'id')) === null || self::told($a, 'slots') !== self::SLOTS) {
            $this->due = $a === null ? $now + self::SOON : $this->due;
            return false;
        }
        $shards = [];
        foreach (self::told($a, 'shards') as $x) {
            $i = strrpos($x, ':');
            $shards[] = [trim(substr($x, 0, $i), '[]'), (int) substr($x, $i + 1)];
        }
        if (count($shards) < 2) {
            return false;
        }
        foreach ($shards as [$h, $p]) { // behind a port mapping they may be out of reach, or be another's
            $a = $ask($h, $p);
            if (self::told($a, 'id') !== $id) {
                $this->due = $a === null ? $now + self::SOON : $this->due;
                return false;
            }
        }
        $this->shards = $shards;
        $this->version++;
        return true;
    }

    /** These were not there: the server may have been restarted with others. */
    public function lost(int $version): void
    {
        if ($this->version === $version && $this->shards) {
            $this->shards = [];
            $this->version++;
            $this->due = 0.0;
        }
    }

    private static function told(mixed $a, string $what): mixed
    {
        if (!is_array($a)) {
            return null;
        }
        if (array_is_list($a)) {
            $i = array_search($what, $a, true);
            return $i === false ? null : $a[$i + 1] ?? null;
        }
        return $a[$what] ?? null;
    }
}
