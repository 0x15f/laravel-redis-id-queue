<?php

/**
 * Read counters on an otherwise isolated Redis server over a separate RESP2
 * connection. All measured clients must finish reading their replies before
 * each snapshot. Bytes are Redis protocol bytes, excluding TCP/TLS framing.
 */
final class RedisMeter
{
    private const REQUEST = "*1\r\n\$4\r\nINFO\r\n";

    /** @var resource */
    private $socket;

    private int $sequence = 0;

    public function __construct(string $host, int $port)
    {
        $this->socket = stream_socket_client("tcp://$host:$port", $code, $message, 5);
        if (! $this->socket) {
            throw new RuntimeException("Redis meter connection failed: $message ($code)");
        }
        stream_set_timeout($this->socket, 5);
    }

    public function snapshot(): array
    {
        if (fwrite($this->socket, self::REQUEST) !== strlen(self::REQUEST)) {
            throw new RuntimeException('Failed to write Redis INFO');
        }
        $header = fgets($this->socket);
        if (! $header || ! preg_match('/^\$(\d+)\r\n$/D', $header, $match)) {
            throw new RuntimeException('Invalid Redis INFO header: '.trim((string) $header));
        }
        $length = (int) $match[1] + 2;
        $response = stream_get_contents($this->socket, $length);
        if ($response === false || strlen($response) !== $length || ! str_ends_with($response, "\r\n")) {
            throw new RuntimeException('Truncated Redis INFO response');
        }
        $keys = [
            'run_id', 'total_net_input_bytes', 'total_net_output_bytes', 'total_commands_processed',
            'used_cpu_sys', 'used_cpu_user', 'used_memory', 'used_memory_peak',
        ];
        $raw = [];
        foreach (explode("\r\n", $response) as $line) {
            $entry = explode(':', $line, 2);
            if (count($entry) === 2 && in_array($entry[0], $keys, true)) {
                $raw[$entry[0]] = $entry[1];
            }
        }
        if ($missing = array_diff($keys, array_keys($raw))) {
            throw new RuntimeException('Missing Redis INFO fields: '.implode(', ', $missing));
        }

        $result = [
            'meter' => spl_object_id($this),
            'sequence' => ++$this->sequence,
            'reply_bytes' => strlen($header) + $length,
            'run_id' => $raw['run_id'],
            'cpu_user_us' => (int) round((float) $raw['used_cpu_user'] * 1e6),
            'cpu_sys_us' => (int) round((float) $raw['used_cpu_sys'] * 1e6),
        ];
        foreach (['total_net_input_bytes', 'total_net_output_bytes', 'total_commands_processed', 'used_memory', 'used_memory_peak'] as $key) {
            $result[$key] = (int) $raw[$key];
        }

        return $result;
    }

    public static function delta(array $before, array $after): array
    {
        if ($before['meter'] !== $after['meter'] || $before['run_id'] !== $after['run_id']
            || $after['sequence'] !== $before['sequence'] + 1) {
            throw new InvalidArgumentException('Use consecutive snapshots of the same Redis meter and server');
        }

        // The second INFO counts its own request but not its reply.
        // The first INFO's reply was emitted after its own counter snapshot.
        $in = $after['total_net_input_bytes'] - $before['total_net_input_bytes'] - strlen(self::REQUEST);
        $out = $after['total_net_output_bytes'] - $before['total_net_output_bytes'] - $before['reply_bytes'];
        $commands = $after['total_commands_processed'] - $before['total_commands_processed'] - 1;
        $user = $after['cpu_user_us'] - $before['cpu_user_us'];
        $sys = $after['cpu_sys_us'] - $before['cpu_sys_us'];
        if (min($in, $out, $commands, $user, $sys) < 0) {
            throw new RuntimeException('Inconsistent Redis counters. Check for resets and pending replies.');
        }

        // CPU includes Redis background activity and the cost of sampling.
        // The high-water mark applies to the server lifetime, not this interval.
        return [
            'in_bytes' => $in,
            'out_bytes' => $out,
            'total_bytes' => $in + $out,
            'commands' => $commands,
            'cpu_user_us' => $user,
            'cpu_sys_us' => $sys,
            'cpu_us' => $user + $sys,
            'memory_before_bytes' => $before['used_memory'],
            'memory_after_bytes' => $after['used_memory'],
            'memory_delta_bytes' => $after['used_memory'] - $before['used_memory'],
            'peak_bytes' => $after['used_memory_peak'],
        ];
    }
}

