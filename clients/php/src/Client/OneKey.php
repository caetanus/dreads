<?php

// Made by bin/generate from phpredis 6.3.0.

namespace Dreads\Client;

/** @internal */
abstract class OneKey extends \Redis
{
    abstract protected function dreadsOf(string $key): ?\Redis;

    abstract protected function dreadsAfter(\Redis $c): void;

    public function append(string $key, mixed $value): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::append(...\func_get_args());
        }
        try {
            return $c->append(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function bitcount(string $key, int $start = 0, int $end = -1, bool $bybit = false): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::bitcount(...\func_get_args());
        }
        try {
            return $c->bitcount(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function bitpos(string $key, bool $bit, int $start = 0, int $end = -1, bool $bybit = false): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::bitpos(...\func_get_args());
        }
        try {
            return $c->bitpos(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function decr(string $key, int $by = 1): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::decr(...\func_get_args());
        }
        try {
            return $c->decr(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function decrBy(string $key, int $value): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::decrBy(...\func_get_args());
        }
        try {
            return $c->decrBy(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function delifeq(string $key, mixed $value): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::delifeq(...\func_get_args());
        }
        try {
            return $c->delifeq(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function dump(string $key): \Redis|string|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::dump(...\func_get_args());
        }
        try {
            return $c->dump(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function expire(string $key, int $timeout, ?string $mode = NULL): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::expire(...\func_get_args());
        }
        try {
            return $c->expire(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function expireAt(string $key, int $timestamp, ?string $mode = NULL): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::expireAt(...\func_get_args());
        }
        try {
            return $c->expireAt(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function expiretime(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::expiretime(...\func_get_args());
        }
        try {
            return $c->expiretime(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function pexpiretime(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::pexpiretime(...\func_get_args());
        }
        try {
            return $c->pexpiretime(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function geoadd(string $key, float $lng, float $lat, string $member, mixed ...$other_triples_and_options): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::geoadd(...\func_get_args());
        }
        try {
            return $c->geoadd(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function geodist(string $key, string $src, string $dst, ?string $unit = NULL): \Redis|float|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::geodist(...\func_get_args());
        }
        try {
            return $c->geodist(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function geohash(string $key, string $member, string ...$other_members): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::geohash(...\func_get_args());
        }
        try {
            return $c->geohash(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function geopos(string $key, string $member, string ...$other_members): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::geopos(...\func_get_args());
        }
        try {
            return $c->geopos(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function georadius_ro(string $key, float $lng, float $lat, float $radius, string $unit, array $options = array (
)): mixed
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::georadius_ro(...\func_get_args());
        }
        try {
            return $c->georadius_ro(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function georadiusbymember_ro(string $key, string $member, float $radius, string $unit, array $options = array (
)): mixed
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::georadiusbymember_ro(...\func_get_args());
        }
        try {
            return $c->georadiusbymember_ro(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function geosearch(string $key, array|string $position, array|int|float $shape, string $unit, array $options = array (
)): array
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::geosearch(...\func_get_args());
        }
        try {
            return $c->geosearch(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function get(string $key): mixed
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::get(...\func_get_args());
        }
        try {
            return $c->get(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function getBit(string $key, int $idx): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::getBit(...\func_get_args());
        }
        try {
            return $c->getBit(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function getEx(string $key, array $options = array (
)): \Redis|string|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::getEx(...\func_get_args());
        }
        try {
            return $c->getEx(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function getDel(string $key): \Redis|string|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::getDel(...\func_get_args());
        }
        try {
            return $c->getDel(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function getRange(string $key, int $start, int $end): \Redis|string|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::getRange(...\func_get_args());
        }
        try {
            return $c->getRange(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function getset(string $key, mixed $value): \Redis|string|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::getset(...\func_get_args());
        }
        try {
            return $c->getset(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hDel(string $key, string $field, string ...$other_fields): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hDel(...\func_get_args());
        }
        try {
            return $c->hDel(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hExists(string $key, string $field): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hExists(...\func_get_args());
        }
        try {
            return $c->hExists(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hGet(string $key, string $member): mixed
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hGet(...\func_get_args());
        }
        try {
            return $c->hGet(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hGetAll(string $key): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hGetAll(...\func_get_args());
        }
        try {
            return $c->hGetAll(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hIncrBy(string $key, string $field, int $value): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hIncrBy(...\func_get_args());
        }
        try {
            return $c->hIncrBy(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hIncrByFloat(string $key, string $field, float $value): \Redis|float|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hIncrByFloat(...\func_get_args());
        }
        try {
            return $c->hIncrByFloat(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hKeys(string $key): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hKeys(...\func_get_args());
        }
        try {
            return $c->hKeys(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hLen(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hLen(...\func_get_args());
        }
        try {
            return $c->hLen(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hMget(string $key, array $fields): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hMget(...\func_get_args());
        }
        try {
            return $c->hMget(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hgetex(string $key, array $fields, array|string|null $expiry = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hgetex(...\func_get_args());
        }
        try {
            return $c->hgetex(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hsetex(string $key, array $fields, ?array $expiry = NULL): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hsetex(...\func_get_args());
        }
        try {
            return $c->hsetex(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hgetdel(string $key, array $fields): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hgetdel(...\func_get_args());
        }
        try {
            return $c->hgetdel(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hMset(string $key, array $fieldvals): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hMset(...\func_get_args());
        }
        try {
            return $c->hMset(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hRandField(string $key, ?array $options = NULL): \Redis|array|string|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hRandField(...\func_get_args());
        }
        try {
            return $c->hRandField(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hSet(string $key, mixed ...$fields_and_vals): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hSet(...\func_get_args());
        }
        try {
            return $c->hSet(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hSetNx(string $key, string $field, mixed $value): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hSetNx(...\func_get_args());
        }
        try {
            return $c->hSetNx(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hStrLen(string $key, string $field): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hStrLen(...\func_get_args());
        }
        try {
            return $c->hStrLen(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hVals(string $key): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hVals(...\func_get_args());
        }
        try {
            return $c->hVals(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hexpire(string $key, int $ttl, array $fields, ?string $mode = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hexpire(...\func_get_args());
        }
        try {
            return $c->hexpire(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hpexpire(string $key, int $ttl, array $fields, ?string $mode = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hpexpire(...\func_get_args());
        }
        try {
            return $c->hpexpire(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hexpireat(string $key, int $time, array $fields, ?string $mode = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hexpireat(...\func_get_args());
        }
        try {
            return $c->hexpireat(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hpexpireat(string $key, int $mstime, array $fields, ?string $mode = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hpexpireat(...\func_get_args());
        }
        try {
            return $c->hpexpireat(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function httl(string $key, array $fields): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::httl(...\func_get_args());
        }
        try {
            return $c->httl(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hpttl(string $key, array $fields): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hpttl(...\func_get_args());
        }
        try {
            return $c->hpttl(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hexpiretime(string $key, array $fields): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hexpiretime(...\func_get_args());
        }
        try {
            return $c->hexpiretime(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hpexpiretime(string $key, array $fields): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hpexpiretime(...\func_get_args());
        }
        try {
            return $c->hpexpiretime(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hpersist(string $key, array $fields): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hpersist(...\func_get_args());
        }
        try {
            return $c->hpersist(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function hscan(string $key, string|int|null &$iterator, ?string $pattern = NULL, int $count = 0): \Redis|array|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::hscan($key, $iterator, $pattern, $count);
        }
        try {
            return $c->hscan($key, $iterator, $pattern, $count);
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function incr(string $key, int $by = 1): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::incr(...\func_get_args());
        }
        try {
            return $c->incr(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function incrBy(string $key, int $value): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::incrBy(...\func_get_args());
        }
        try {
            return $c->incrBy(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function incrByFloat(string $key, float $value): \Redis|float|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::incrByFloat(...\func_get_args());
        }
        try {
            return $c->incrByFloat(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function lInsert(string $key, string $pos, mixed $pivot, mixed $value)
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::lInsert(...\func_get_args());
        }
        try {
            return $c->lInsert(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function lLen(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::lLen(...\func_get_args());
        }
        try {
            return $c->lLen(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function lPop(string $key, int $count = 0): \Redis|array|string|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::lPop(...\func_get_args());
        }
        try {
            return $c->lPop(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function lPos(string $key, mixed $value, ?array $options = NULL): \Redis|array|int|bool|null
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::lPos(...\func_get_args());
        }
        try {
            return $c->lPos(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function lPush(string $key, mixed ...$elements): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::lPush(...\func_get_args());
        }
        try {
            return $c->lPush(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function rPush(string $key, mixed ...$elements): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::rPush(...\func_get_args());
        }
        try {
            return $c->rPush(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function lPushx(string $key, mixed $value): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::lPushx(...\func_get_args());
        }
        try {
            return $c->lPushx(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function rPushx(string $key, mixed $value): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::rPushx(...\func_get_args());
        }
        try {
            return $c->rPushx(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function lSet(string $key, int $index, mixed $value): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::lSet(...\func_get_args());
        }
        try {
            return $c->lSet(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function lindex(string $key, int $index): mixed
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::lindex(...\func_get_args());
        }
        try {
            return $c->lindex(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function lrange(string $key, int $start, int $end): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::lrange(...\func_get_args());
        }
        try {
            return $c->lrange(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function lrem(string $key, mixed $value, int $count = 0): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::lrem(...\func_get_args());
        }
        try {
            return $c->lrem(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function ltrim(string $key, int $start, int $end): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::ltrim(...\func_get_args());
        }
        try {
            return $c->ltrim(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function persist(string $key): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::persist(...\func_get_args());
        }
        try {
            return $c->persist(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function pexpire(string $key, int $timeout, ?string $mode = NULL): bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::pexpire(...\func_get_args());
        }
        try {
            return $c->pexpire(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function pexpireAt(string $key, int $timestamp, ?string $mode = NULL): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::pexpireAt(...\func_get_args());
        }
        try {
            return $c->pexpireAt(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function pfadd(string $key, array $elements): \Redis|int
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::pfadd(...\func_get_args());
        }
        try {
            return $c->pfadd(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function psetex(string $key, int $expire, mixed $value): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::psetex(...\func_get_args());
        }
        try {
            return $c->psetex(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function pttl(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::pttl(...\func_get_args());
        }
        try {
            return $c->pttl(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function rPop(string $key, int $count = 0): \Redis|array|string|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::rPop(...\func_get_args());
        }
        try {
            return $c->rPop(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function restore(string $key, int $ttl, string $value, ?array $options = NULL): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::restore(...\func_get_args());
        }
        try {
            return $c->restore(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function sAdd(string $key, mixed $value, mixed ...$other_values): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::sAdd(...\func_get_args());
        }
        try {
            return $c->sAdd(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function sMembers(string $key): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::sMembers(...\func_get_args());
        }
        try {
            return $c->sMembers(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function sMisMember(string $key, string $member, string ...$other_members): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::sMisMember(...\func_get_args());
        }
        try {
            return $c->sMisMember(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function sPop(string $key, int $count = 0): \Redis|array|string|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::sPop(...\func_get_args());
        }
        try {
            return $c->sPop(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function sRandMember(string $key, int $count = 0): mixed
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::sRandMember(...\func_get_args());
        }
        try {
            return $c->sRandMember(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function scard(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::scard(...\func_get_args());
        }
        try {
            return $c->scard(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function set(string $key, mixed $value, mixed $options = NULL): \Redis|string|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::set(...\func_get_args());
        }
        try {
            return $c->set(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function setBit(string $key, int $idx, bool $value): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::setBit(...\func_get_args());
        }
        try {
            return $c->setBit(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function setRange(string $key, int $index, string $value): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::setRange(...\func_get_args());
        }
        try {
            return $c->setRange(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function setex(string $key, int $expire, mixed $value)
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::setex(...\func_get_args());
        }
        try {
            return $c->setex(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function setnx(string $key, mixed $value): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::setnx(...\func_get_args());
        }
        try {
            return $c->setnx(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function sismember(string $key, mixed $value): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::sismember(...\func_get_args());
        }
        try {
            return $c->sismember(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function srem(string $key, mixed $value, mixed ...$other_values): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::srem(...\func_get_args());
        }
        try {
            return $c->srem(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function sscan(string $key, string|int|null &$iterator, ?string $pattern = NULL, int $count = 0): array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::sscan($key, $iterator, $pattern, $count);
        }
        try {
            return $c->sscan($key, $iterator, $pattern, $count);
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function strlen(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::strlen(...\func_get_args());
        }
        try {
            return $c->strlen(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function ttl(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::ttl(...\func_get_args());
        }
        try {
            return $c->ttl(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function type(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::type(...\func_get_args());
        }
        try {
            return $c->type(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function xack(string $key, string $group, array $ids): int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::xack(...\func_get_args());
        }
        try {
            return $c->xack(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function xadd(string $key, string $id, array $values, int $maxlen = 0, bool $approx = false, bool $nomkstream = false): \Redis|string|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::xadd(...\func_get_args());
        }
        try {
            return $c->xadd(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function xautoclaim(string $key, string $group, string $consumer, int $min_idle, string $start, int $count = -1, bool $justid = false): \Redis|array|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::xautoclaim(...\func_get_args());
        }
        try {
            return $c->xautoclaim(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function xclaim(string $key, string $group, string $consumer, int $min_idle, array $ids, array $options): \Redis|array|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::xclaim(...\func_get_args());
        }
        try {
            return $c->xclaim(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function xdel(string $key, array $ids): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::xdel(...\func_get_args());
        }
        try {
            return $c->xdel(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function xlen(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::xlen(...\func_get_args());
        }
        try {
            return $c->xlen(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function xpending(string $key, string $group, ?string $start = NULL, ?string $end = NULL, int $count = -1, ?string $consumer = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::xpending(...\func_get_args());
        }
        try {
            return $c->xpending(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function xrange(string $key, string $start, string $end, int $count = -1): \Redis|array|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::xrange(...\func_get_args());
        }
        try {
            return $c->xrange(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function xrevrange(string $key, string $end, string $start, int $count = -1): \Redis|array|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::xrevrange(...\func_get_args());
        }
        try {
            return $c->xrevrange(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vadd(string $key, array $values, mixed $element, ?array $options = NULL): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vadd(...\func_get_args());
        }
        try {
            return $c->vadd(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vsim(string $key, mixed $member, ?array $options = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vsim(...\func_get_args());
        }
        try {
            return $c->vsim(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vcard(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vcard(...\func_get_args());
        }
        try {
            return $c->vcard(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vdim(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vdim(...\func_get_args());
        }
        try {
            return $c->vdim(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vinfo(string $key): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vinfo(...\func_get_args());
        }
        try {
            return $c->vinfo(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vismember(string $key, mixed $member): \Redis|bool
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vismember(...\func_get_args());
        }
        try {
            return $c->vismember(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vemb(string $key, mixed $member, bool $raw = false): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vemb(...\func_get_args());
        }
        try {
            return $c->vemb(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vrandmember(string $key, int $count = 0): \Redis|array|string|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vrandmember(...\func_get_args());
        }
        try {
            return $c->vrandmember(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vrem(string $key, mixed $member): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vrem(...\func_get_args());
        }
        try {
            return $c->vrem(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vsetattr(string $key, mixed $member, array|string $attributes): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vsetattr(...\func_get_args());
        }
        try {
            return $c->vsetattr(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vgetattr(string $key, mixed $member, bool $decode = true): \Redis|array|string|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vgetattr(...\func_get_args());
        }
        try {
            return $c->vgetattr(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function vlinks(string $key, mixed $member, bool $withscores = false): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::vlinks(...\func_get_args());
        }
        try {
            return $c->vlinks(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function xtrim(string $key, string $threshold, bool $approx = false, bool $minid = false, int $limit = -1): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::xtrim(...\func_get_args());
        }
        try {
            return $c->xtrim(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zAdd(string $key, array|float $score_or_options, mixed ...$more_scores_and_mems): \Redis|int|float|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zAdd(...\func_get_args());
        }
        try {
            return $c->zAdd(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zCard(string $key): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zCard(...\func_get_args());
        }
        try {
            return $c->zCard(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zCount(string $key, string|int $start, string|int $end): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zCount(...\func_get_args());
        }
        try {
            return $c->zCount(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zIncrBy(string $key, float $value, mixed $member): \Redis|float|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zIncrBy(...\func_get_args());
        }
        try {
            return $c->zIncrBy(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zLexCount(string $key, string $min, string $max): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zLexCount(...\func_get_args());
        }
        try {
            return $c->zLexCount(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zMscore(string $key, mixed $member, mixed ...$other_members): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zMscore(...\func_get_args());
        }
        try {
            return $c->zMscore(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zPopMax(string $key, ?int $count = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zPopMax(...\func_get_args());
        }
        try {
            return $c->zPopMax(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zPopMin(string $key, ?int $count = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zPopMin(...\func_get_args());
        }
        try {
            return $c->zPopMin(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRange(string $key, string|int $start, string|int $end, array|bool|null $options = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRange(...\func_get_args());
        }
        try {
            return $c->zRange(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRangeByLex(string $key, string $min, string $max, int $offset = -1, int $count = -1): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRangeByLex(...\func_get_args());
        }
        try {
            return $c->zRangeByLex(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRangeByScore(string $key, string $start, string $end, array $options = array (
)): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRangeByScore(...\func_get_args());
        }
        try {
            return $c->zRangeByScore(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRandMember(string $key, ?array $options = NULL): \Redis|array|string
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRandMember(...\func_get_args());
        }
        try {
            return $c->zRandMember(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRank(string $key, mixed $member): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRank(...\func_get_args());
        }
        try {
            return $c->zRank(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRem(mixed $key, mixed $member, mixed ...$other_members): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRem(...\func_get_args());
        }
        try {
            return $c->zRem(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRemRangeByLex(string $key, string $min, string $max): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRemRangeByLex(...\func_get_args());
        }
        try {
            return $c->zRemRangeByLex(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRemRangeByRank(string $key, int $start, int $end): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRemRangeByRank(...\func_get_args());
        }
        try {
            return $c->zRemRangeByRank(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRemRangeByScore(string $key, string $start, string $end): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRemRangeByScore(...\func_get_args());
        }
        try {
            return $c->zRemRangeByScore(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRevRange(string $key, int $start, int $end, mixed $scores = NULL): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRevRange(...\func_get_args());
        }
        try {
            return $c->zRevRange(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRevRangeByLex(string $key, string $max, string $min, int $offset = -1, int $count = -1): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRevRangeByLex(...\func_get_args());
        }
        try {
            return $c->zRevRangeByLex(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRevRangeByScore(string $key, string $max, string $min, array|bool $options = array (
)): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRevRangeByScore(...\func_get_args());
        }
        try {
            return $c->zRevRangeByScore(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zRevRank(string $key, mixed $member): \Redis|int|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zRevRank(...\func_get_args());
        }
        try {
            return $c->zRevRank(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zScore(string $key, mixed $member): \Redis|float|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zScore(...\func_get_args());
        }
        try {
            return $c->zScore(...\func_get_args());
        } finally {
            $this->dreadsAfter($c);
        }
    }

    public function zscan(string $key, string|int|null &$iterator, ?string $pattern = NULL, int $count = 0): \Redis|array|false
    {
        if (($c = $this->dreadsOf($key)) === null) {
            return parent::zscan($key, $iterator, $pattern, $count);
        }
        try {
            return $c->zscan($key, $iterator, $pattern, $count);
        } finally {
            $this->dreadsAfter($c);
        }
    }
}
