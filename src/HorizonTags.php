<?php

namespace IdQueue;

use Laravel\Horizon\Repositories\RedisTagRepository;

final class HorizonTags extends RedisTagRepository
{
    public function monitored(array $tags)
    {
        return $tags === [] ? [] : parent::monitored($tags);
    }
}
