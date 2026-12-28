<?php

declare(strict_types=1);

namespace Dreads\Predis;

use Dreads\Client\Commands;
use Dreads\Client\Topology;
use Predis\Command\CommandInterface;
use Predis\Command\RawCommand;
use Predis\CommunicationException;
use Predis\Connection\NodeConnectionInterface;
use Predis\PredisException;

/**
 * Predis\Client, for dreads and for Redis alike. With a dreads that has a port for each shard, a client that has
 * had a hundred commands sends those about one key straight to the shard that owns it.
 */
class Client extends \Predis\Client
{
    private int $dreadsCount = 0;
    private int|null|false $dreadsWorth = false;
    private ?Topology $dreadsTopology = null;
    private int $dreadsVersion = -1;
    /** @var array<int, \Predis\Client> */
    private array $dreadsShards = [];

    /** Whether the shards are known, after asking for them if they are not. There is no need for it. */
    public function findShards(): bool
    {
        if ($this->dreadsWorth() === null) {
            return false;
        }
        $this->dreadsCount = $this->dreadsWorth;
        return $this->dreadsFind();
    }

    public function executeCommand(CommandInterface $command)
    {
        $c = $this->dreadsOf($command);
        if ($c === null) {
            return parent::executeCommand($command);
        }
        try {
            return $c->executeCommand($command);
        } catch (CommunicationException $e) {
            $this->dreadsTopology->lost($this->dreadsVersion);
            parent::disconnect(); // most likely the server is gone, and this connection with it
            throw $e;
        }
    }

    public function disconnect()
    {
        $this->dreadsClose();
        parent::disconnect();
    }

    private function dreadsOf(CommandInterface $command): ?\Predis\Client
    {
        if (($this->dreadsWorth === false ? $this->dreadsWorth() : $this->dreadsWorth) === null) {
            return null;
        }
        $name = $command->getId();
        $key = $command->getArgument(0);
        if (!isset(Commands::ONE_KEY[$name])) {
            if (Commands::state($name, $key)) {
                $this->dreadsWorth = null; // from now on all goes by this one connection
                $this->dreadsClose();
            }
            return null;
        }
        if ($this->dreadsCount++ < $this->dreadsWorth || $key === null || !$this->dreadsFind()) {
            return null;
        }
        $t = $this->dreadsTopology;
        if ($this->dreadsVersion !== $t->version) {
            $this->dreadsClose();
            $this->dreadsVersion = $t->version;
        }
        $i = $t->shard((string) $key);
        try {
            $c = $this->dreadsShards[$i] ??= $this->dreadsClient(...$t->shards[$i]);
            $c->connect();
            return $c;
        } catch (PredisException) { // (nothing was sent: by the usual port)
            $t->lost($this->dreadsVersion);
            return null;
        }
    }

    private function dreadsWorth(): ?int
    {
        $c = $this->getConnection();
        $p = $c instanceof NodeConnectionInterface ? $c->getParameters() : null;
        $tcp = $p !== null && in_array($p->scheme, ['tcp', 'redis'], true) && !isset($p->path);
        return $this->dreadsWorth = $tcp ? Topology::worth() : null;
    }

    private function dreadsFind(): bool
    {
        $p = $this->getConnection()->getParameters();
        $this->dreadsTopology ??= Topology::of((string) $p->host, (int) $p->port, [$p->username, $p->password]);
        $ask = function (string $host, int $port): mixed {
            $c = $this->dreadsClient($host, $port, ['timeout' => 1.0, 'read_write_timeout' => 1.0]);
            try {
                return $c->executeCommand(new RawCommand('DREADS', ['SHARDS']));
            } catch (CommunicationException) {
                return null;
            } catch (PredisException) {
                return false;
            } finally {
                $c->disconnect();
            }
        };
        return $this->dreadsTopology->check((string) $p->host, (int) $p->port, $ask);
    }

    /** One like this, somewhere else. (The prefix is in the command by then.) */
    private function dreadsClient(string $host, int $port, array $more = []): \Predis\Client
    {
        $p = ['host' => $host, 'port' => $port] + $more + $this->getConnection()->getParameters()->toArray();
        $options = $this->getOptions();
        return new \Predis\Client($p, ['connections' => $options->connections, 'exceptions' => $options->exceptions]);
    }

    private function dreadsClose(): void
    {
        foreach ($this->dreadsShards as $c) {
            $c->disconnect();
        }
        $this->dreadsShards = [];
    }
}
