<?php

namespace IdQueue\Console;

use Illuminate\Queue\QueueManager;
use Illuminate\Support\Arr;
use Laravel\Horizon\Console\ClearCommand;
use Laravel\Horizon\Contracts\JobRepository;
use LogicException;

final class ClearHorizonQueue extends ClearCommand
{
    public function handle(JobRepository $jobRepository, QueueManager $manager)
    {
        $name = $this->argument('connection') ?: (Arr::first(config('horizon.defaults', []))['connection'] ?? 'redis');
        $config = config("queue.connections.$name", []);
        if (in_array($config['driver'] ?? null, ['redis-id', 'horizon-id'], true)
            && ($config['migration'] ?? 'off') !== 'off') {
            throw new LogicException('Horizon clearing is disabled while reading both queue formats.');
        }

        return parent::handle($jobRepository, $manager);
    }
}
