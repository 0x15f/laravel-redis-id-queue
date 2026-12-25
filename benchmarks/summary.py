#!/usr/bin/env python3
"""Group trials and compare medians against stock Horizon on the same input."""
import csv
import json
import sys
from collections import defaultdict
from statistics import median

def measure(row):
    n=row['n']
    a,b,c=(row[p] for p in ['enqueue','drain','dashboard'])
    phases=(a,b,c)
    x,y,z=(p['redis'] for p in phases)
    assert all(r['total_bytes']==r['in_bytes']+r['out_bytes'] for r in (x,y,z))
    assert row['redis_retained_delta']==y['memory_after_bytes']-x['memory_before_bytes']
    return dict(
        accepted_pct=100*row['compressed']/n,
        enqueue_B=x['total_bytes']/n,
        drain_B=y['total_bytes']/n,
        queue_B=(x['total_bytes']+y['total_bytes'])/n,
        read_B=z['total_bytes']/n,
        resp_B=sum(p['redis']['total_bytes'] for p in phases)/n,
        to_redis_B=sum(p['redis']['in_bytes'] for p in phases)/n,
        from_redis_B=sum(p['redis']['out_bytes'] for p in phases)/n,
        jobs_s=n*1e6/(a['elapsed_us']+b['elapsed_us']),
        full_s=n*1e6/sum(p['elapsed_us'] for p in phases),
        enqueue_s=n*1e6/a['elapsed_us'], drain_s=n*1e6/b['elapsed_us'],
        read_s=n*1e6/c['elapsed_us'],
        php_us=(a['php_cpu_us']+b['php_cpu_us'])/n,
        redis_us=(x['cpu_us']+y['cpu_us'])/n,
        cpu_us=(a['php_cpu_us']+b['php_cpu_us']+x['cpu_us']+y['cpu_us'])/n,
        read_php_us=c['php_cpu_us']/n,read_redis_us=z['cpu_us']/n,
        full_cpu_us=sum(p['php_cpu_us']+p['redis']['cpu_us'] for p in phases)/n,
        php_extra_B=max(a['php_extra_bytes'],b['php_extra_bytes']),
        read_extra_B=c['php_extra_bytes'],
        php_peak_B=max(p['php_peak_bytes'] for p in phases),
        redis_queued_B=x['memory_delta_bytes']/n,
        redis_retained_B=row['redis_retained_delta']/n,
    )

def analyze(source):
    groups=defaultdict(list)
    seen=set()
    with open(source) as f:
        for row in map(json.loads,f):
            k=tuple(row[key] for key in ('kind','size','monitored','codec'))
            assert (*k,row['repeat']) not in seen
            seen.add((*k,row['repeat']))
            assert row['compressed']==0 or row['codec'] not in ('stock','none')
            groups[k].append((row['n'],measure(row)))
    output={}
    for k, samples in sorted(groups.items()):
        data=[m for n,m in samples]
        result=dict(zip(('kind','size','monitored','codec'),k))
        result.update(reps=len(data),jobs=sum(n for n,m in samples))
        result.update({field:median(m[field] for m in data) for field in data[0]})
        for field in ['resp_B','jobs_s','full_cpu_us','redis_retained_B','php_extra_B']:
            result[field+'_min']=min(m[field] for m in data)
            result[field+'_max']=max(m[field] for m in data)
        output[k]=result
    for k,result in output.items():
        base=output[(*k[:3],'stock')]
        for field in ['resp_B','queue_B','read_B','jobs_s','php_us','redis_us','cpu_us',
                      'full_cpu_us','php_extra_B','read_extra_B','redis_queued_B','redis_retained_B']:
            result[field+'_change_pct']=100*(result[field]/base[field]-1) if base[field] else None
    return output

if __name__=='__main__':
    rows=analyze(sys.argv[1])
    with open(sys.argv[2],'w') as f:
        writer=csv.DictWriter(f,fieldnames=list(next(iter(rows.values()))))
        writer.writeheader()
        for row in rows.values():
            writer.writerow({k:round(v,4) if isinstance(v,float) else v for k,v in row.items()})
    print(len(rows),'groups,',sum(r['jobs'] for r in rows.values()),'verified jobs')
