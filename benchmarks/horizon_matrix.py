#!/usr/bin/env python3
"""Run one isolated, guarded Horizon benchmark matrix. See TESTING.md."""
import os, sys, json, subprocess, pathlib, time, random
here = pathlib.Path(__file__).resolve().parent
stock, output = sys.argv[1:3]
port = os.environ['BENCH_DISPOSABLE_REDIS_PORT']
assert port == os.environ['REDIS_PORT']
sizes={256:180, 1024:150, 4096:110, 16384:80, 65536:56, 262144:24, 1048576:10}
cases=[(kind,size,0) for kind in ('catalog','mixed','opaque') for size in sizes]
cases.extend(('catalog',size,1) for size in (4096,65536,1048576))
long='--focus' in sys.argv
if long:
    cases=[('catalog',65536,0),('catalog',65536,1)]
    sizes={65536:240}
order=['stock','prior','none','zstd','lz4']
start=time.time()
with open(output,'x') as f:
    i=0
    for rep in range(1,6 if long else 4):
        random.Random(3700+rep).shuffle(cases)
        for kind,size,tags in cases:
            pos=(2*rep+list(sizes).index(size)+tags)%len(order)
            for codec in order[pos:]+order[:pos]:
                cmd=['php','-d','memory_limit=512M',str(here/'horizon.php'),stock,port,codec,kind,str(size),str(sizes[size]),str(rep)]
                row=json.loads(subprocess.check_output(cmd,env=dict(os.environ,BENCH_TAGS=str(tags)),text=True))
                assert (codec,size,kind,tags)==(row['codec'],row['size'],row['kind'],row['monitored'])
                assert row['dashboard']['redis']['total_bytes']>0 and row['n']==sizes[size]
                f.write(json.dumps(row,separators=(',',':'))+'\n')
                f.flush()
                i+=1
                if i==1 or i%10==0 or long:
                    print(i, int(time.time()-start), 'seconds',flush=True)

