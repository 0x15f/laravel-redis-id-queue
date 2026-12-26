<?php

declare(strict_types=1);

/** For an otherwise idle, disposable Redis pair. Never include the observer in client traffic. */
final class ReplicationMeter
{
    private Redis $replica;
    private array $connections;
    private array $ids = [];

    public function __construct(private Redis $primary)
    {
        $this->replica = new Redis;
        $this->replica->connect('127.0.0.1', 16437, 2);
        if ($primary->getHost() !== '127.0.0.1' || $primary->getPort() !== 16436
            || ! getenv('BENCH_REDIS_ID') || $primary->info('server')['run_id'] !== getenv('BENCH_REDIS_ID')
            || ! getenv('BENCH_REPLICA_ID') || $this->replica->info('server')['run_id'] !== getenv('BENCH_REPLICA_ID')) {
            throw new RuntimeException('Wrong disposable Redis pair');
        }
        $this->sync();
    }

    public function start(): void
    {
        $this->connections = app('redis')->connections();
        if (! isset($this->connections['default'], $this->connections['horizon'])) {
            throw new RuntimeException('Missing queue or Horizon client');
        }
        foreach ($this->connections as $connection) {
            $client = $connection->client();
            if (! $client instanceof Redis || $client === $this->primary || $client->getHost() !== '127.0.0.1'
                || $client->getPort() !== 16436 || $client->getDBNum() !== 0) {
                throw new RuntimeException('Unexpected Laravel client');
            }
            $this->ids[] = (string) $client->rawCommand('CLIENT', 'ID');
        }
        $this->ids = array_values(array_unique($this->ids));
        $this->sync();
    }

    private function sync(): void
    {
        $source = $this->primary->info('replication');
        for ($i = 0; $i < 500; $i++) {
            $copy = $this->replica->info('replication');
            if ($source['role'] !== 'master' || $source['connected_slaves'] !== 1
                || $copy['role'] !== 'slave' || $copy['master_port'] !== 16436
                || $copy['master_host'] !== '127.0.0.1' || $copy['master_link_status'] !== 'up'
                || $copy['master_replid'] !== $source['master_replid']) {
                throw new RuntimeException('Unexpected replication topology');
            }
            if ($copy['slave_repl_offset'] >= $source['master_repl_offset']) {
                return;
            }
            usleep(10000);
        }
        throw new RuntimeException('Replica did not catch up');
    }

    private function snapshot(): array
    {
        $clients = $this->primary->rawCommand('CLIENT', 'LIST', 'ID', ...$this->ids);
        $replication = $this->primary->info('replication');
        if (app('redis')->connections() !== $this->connections || $replication['connected_slaves'] !== 1
            || preg_match_all('/tot-net-in=(\d+) tot-net-out=(\d+)/', $clients, $totals) !== count($this->ids)) {
            throw new RuntimeException('Client set or replica changed during a phase');
        }

        return [array_sum($totals[1]) + array_sum($totals[2]), $replication['master_repl_offset']];
    }

    public function measure(Closure $work): array
    {
        [$inOut, $offset] = $this->snapshot();
        $work();
        [$after, $end] = $this->snapshot();
        if ($after <= $inOut || $end < $offset) {
            throw new RuntimeException('Unexpected Redis counters');
        }

        return ['client_B' => $after - $inOut, 'replication_B' => $end - $offset];
    }

    public function verify(array $ids): void
    {
        $this->sync();
        $history = $this->connections['horizon']->client();
        $prefix = $history->getOption(Redis::OPT_PREFIX);
        if (! $prefix || $this->replica->zCard($prefix.'completed_jobs') !== count($ids)) {
            throw new RuntimeException('Replica completion count mismatch');
        }
        foreach ($ids as $id) {
            $payload = $history->hGet($id, 'payload');
            if (! is_string($payload) || $payload === '' || $this->replica->hGet($prefix.$id, 'status') !== 'completed'
                || $this->replica->hGet($prefix.$id, 'payload') !== $payload
                || $this->replica->zScore($prefix.'completed_jobs', $id) === false) {
                throw new RuntimeException('Replica history mismatch');
            }
        }
    }
}
