<?php
require __DIR__.'/RedisMeter.php';

$meter = new RedisMeter('127.0.0.1', 16389);
$socket = stream_socket_client('tcp://127.0.0.1:16389');
stream_set_timeout($socket, 5);
function frame(string $value): string {
    return '$'.strlen($value)."\r\n".$value."\r\n";
}
function request(string ...$values): string {
    return '*'.count($values)."\r\n".implode('',array_map('frame',$values));
}
function check(string $name,string $write,string $read,int $n): void {
    global $meter,$socket;
    $before = $meter->snapshot();
    if ($write !== '') {
        if (fwrite($socket,$write)!==strlen($write)) throw new RuntimeException('Short request');
        $received = stream_get_contents($socket,strlen($read));
        if ($received !== $read) throw new RuntimeException("Wrong reply at $name");
    }
    $after = $meter->snapshot();
    $delta = RedisMeter::delta($before,$after);
    if ([$delta['in_bytes'],$delta['out_bytes'],$delta['commands']]!==[strlen($write),strlen($read),$n]) {
        throw new RuntimeException("Wrong delta at $name: ".json_encode([$before,$after,$delta,[strlen($write),strlen($read),$n]]));
    }
    echo $name.' '.json_encode($delta).PHP_EOL;
}
check('idle','','',0);
check('ping',request('PING'),"+PONG\r\n",1);
foreach ([0,1,9,10,127,1024,16384,262144,1048576] as $bytes) {
    $key = "key-$bytes";
    $v = substr(str_repeat("\0\r\nabc\$xy",1+(int)($bytes/9)),0,$bytes);
    check("set/get $bytes",request('SET',$key,$v).request('GET',$key),"+OK\r\n".frame($v),2);
}
check('pipeline',str_repeat(request('PING'),2048),str_repeat("+PONG\r\n",2048),2048);
check('idle after','','',0);
try {
    $a=$meter->snapshot(); $meter->snapshot(); $b=$meter->snapshot();
    RedisMeter::delta($a,$b);
    throw new RuntimeException('Non-consecutive snapshots wrongly accepted');
} catch (InvalidArgumentException $e) { echo "Nonconsecutive snapshots rejected.\n"; }

