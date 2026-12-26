<?php

declare(strict_types=1);

use IdQueue\IdQueue;
use Illuminate\Queue\Attributes\Backoff;
use Illuminate\Queue\Attributes\CountCrashesAsExceptions;
use Illuminate\Queue\Attributes\Delay;
use Illuminate\Queue\Attributes\DeleteWhenMissingModels;
use Illuminate\Queue\Attributes\FailOnTimeout;
use Illuminate\Queue\Attributes\MaxExceptions;
use Illuminate\Queue\Attributes\RetryFor;
use Illuminate\Queue\Attributes\Timeout;
use Illuminate\Queue\Attributes\Tries;
use Illuminate\Queue\RedisQueue;

$loader = require $argv[1].'/vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
if (! method_exists(RedisQueue::class, 'getAttributeValue')) {
    echo "SKIP installed Laravel does not read queue attributes\n";
    exit(0);
}

#[Tries(5)]
#[Delay(7)]
trait QueueSettings {}

class TraitJob
{
    use QueueSettings;
}

// Reflection's attribute filter ignores case, even when the declaration
// uses a different spelling from the framework's canonical class name.
#[\Illuminate\Queue\Attributes\tRiEs(9)]
trait MixedCaseSettings {}

class TraitParent
{
    use MixedCaseSettings;
}

#[\Illuminate\Queue\Attributes\tImEoUt(30)]
class TraitChild extends TraitParent {}

#[Attribute(Attribute::TARGET_CLASS)]
class CustomSetting
{
    public function __construct(public int $value) {}
}

#[CustomSetting(7)]
class CustomJob {}

class ChangingJob extends TraitChild
{
    public array $calls = [];
    private array $probes = [];

    public function __construct(public ?int $setting) {}

    public function __isset(string $name): bool
    {
        $this->calls[] = ['isset', $name];
        $this->probes[$name] = ($this->probes[$name] ?? 0) + 1;

        return $this->probes[$name] % 2 === 0;
    }

    public function __get(string $name): ?int
    {
        $this->calls[] = ['get', $name];

        return $this->setting;
    }
}

#[Timeout(120)]
#[Backoff(1, 10)]
#[RetryFor(minutes: 2)]
#[FailOnTimeout]
class ParentJob
{
    use QueueSettings;

    public ?int $tries = 1;
    public ?int $delay;
}

class InheritedJob extends ParentJob {}

#[MaxExceptions(3)]
#[DeleteWhenMissingModels]
#[CountCrashesAsExceptions]
class ChildJob extends ParentJob
{
    public ?int $timeout = 15;
    public ?bool $failOnTimeout = false;
}

class PropertyJob
{
    public ?int $tries = 1;
    public ?int $timeout;
    public ?bool $failOnTimeout = false;
}

class MagicJob
{
    public array $calls = [];

    public function __isset(string $name): bool
    {
        $this->calls[] = ['isset', $name];

        return $name === 'tries';
    }

    public function __get(string $name): int
    {
        $this->calls[] = ['get', $name];

        return count($this->calls);
    }
}

class GetterJob
{
    public function __get(string $name): int
    {
        return 3;
    }
}

// Run the installed framework and driver on separate objects so magic
// property reads or mutations on one cannot affect the other's result.
$stock = (new ReflectionClass(RedisQueue::class))->newInstanceWithoutConstructor();
$driver = (new ReflectionClass(IdQueue::class))->newInstanceWithoutConstructor();
$expected = new ReflectionMethod($stock, 'getAttributeValue');
$actual = new ReflectionMethod($driver, 'getAttributeValue');
$checks = 0;
$compare = static function (object $job) use ($stock, $driver, $expected, $actual, &$checks): void {
    $copy = clone $job;
    foreach ([
        Tries::class => 'tries',
        Delay::class => 'delay',
        Timeout::class => 'timeout',
        FailOnTimeout::class => 'failOnTimeout',
        Backoff::class => 'backoff',
        MaxExceptions::class => 'maxExceptions',
        DeleteWhenMissingModels::class => 'deleteWhenMissingModels',
        CountCrashesAsExceptions::class => 'countCrashesAsExceptions',
        CustomSetting::class => 'customSetting',
        // RetryFor normally has a null property name. Use its equivalent
        // empty string for an actual empty key to avoid PHP 8.5's null offset warning.
        RetryFor::class => property_exists($job, '') ? '' : null,
    ] as $attribute => $property) {
        foreach ([null, 'fallback'] as $default) {
            $want = $expected->invoke($stock, $copy, $attribute, $property, $default);
            $got = $actual->invoke($driver, $job, $attribute, $property, $default);
            if ($want !== $got || (($job instanceof MagicJob || $job instanceof ChangingJob)
                && $job->calls !== $copy->calls)) {
                throw new RuntimeException($job::class." differs from Laravel for $attribute");
            }
            $checks++;
        }
    }
};

foreach ([PropertyJob::class, ChildJob::class] as $class) {
    $job = new $class;
    $compare($job);
    $job->tries = 0;
    $job->timeout = 0;
    $job->failOnTimeout = true;
    $compare($job);
    $compare(new $class);
    $job->tries = $job->timeout = $job->failOnTimeout = null;
    $compare($job);
}

$job = new ParentJob;
$compare($job);
$job->delay = 0;
$compare($job);
$compare(new TraitJob);
$compare(new InheritedJob);
$dynamic = new stdClass;
$compare($dynamic);
$dynamic->delay = 9;
$dynamic->tries = 0;
$dynamic->{''} = 42;
$compare($dynamic);
unset($dynamic->delay, $dynamic->tries, $dynamic->{''});
$compare($dynamic);
$compare(new MagicJob);
$compare(new MagicJob);
$compare(new GetterJob);

// Load the canonical spellings first on case-sensitive PSR-4 filesystems.
if (! class_exists(Tries::class) || ! class_exists(Timeout::class)) {
    throw new RuntimeException('Missing queue attribute classes');
}
$compare(new TraitChild);
$compare(new CustomJob);
$first = new ChangingJob(null);
$second = new ChangingJob(42);
$compare($first);
$compare($second);
$first->setting = 0;
$second->setting = null;
$compare($second);
$compare($first);
$compare($second);
$firstRef = WeakReference::create($first);
$secondRef = WeakReference::create($second);
unset($first, $second);
if ($firstRef->get() || $secondRef->get()) {
    throw new RuntimeException('Attribute lookup retained a job with magic accessors');
}

// Long-lived workers must not hold onto a job after looking up its settings.
$probe = new PropertyJob;
$weak = WeakReference::create($probe);
$compare($probe);
unset($probe);
if ($weak->get() !== null) {
    throw new RuntimeException('Attribute lookup retained the job instance');
}

echo "PASS $checks queue attribute comparisons against Laravel\n";
