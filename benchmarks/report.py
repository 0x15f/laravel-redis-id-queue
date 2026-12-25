from summary import analyze
from pathlib import Path
t=analyze('results/dashboard.jsonl')
f=analyze('results/dashboard-focus.jsonl')
assert len(t)==120 and len(f)==10
assert all(r['reps']==3 for r in t.values()) and all(r['reps']==5 for r in f.values())
assert sum(r['jobs'] for r in t.values())==30090 and sum(r['jobs'] for r in f.values())==12000
names={'stock':'Stock Horizon','prior':'Previous driver','none':'Binary, no codec','zstd':'Binary, Zstd 3','lz4':'Binary, LZ4'}
lines=[]
D=lines.append
D("""# Horizon bandwidth and performance

**The 90% bandwidth target was met for the synthetic catalog workload at 16 KiB and above.** At 64 KiB with no monitored tags, Redis traffic fell from 540,552 to 35,438 bytes per job. That includes enqueue, worker processing, dashboard storage and one full dashboard read. With one monitored tag per job the reduction was 94.2%. Mixed and opaque inputs stayed below the target.

**Cross-zone estimate.** If half of 10 TB matches this 64 KiB untagged workload and the rest is unaffected, the estimate is 4.67 TB saved. If all bytes match, it is 9.34 TB. Those examples require both directions and phases to cross zones in the observed proportions. Apply ratios to bytes by direction, phase and workload. Redis protocol counters exclude replication, TLS, network headers and unrelated data. The experiment ran on loopback with synthetic data. No production traffic was sampled.

Open results/explore.html offline to change dashboard read frequency, matching traffic share and volume. Its figures use the main three-run matrix. The longer confirmation runs below use five repetitions.

## 64 KiB catalog confirmation

Every setting ran five batches of 240 jobs per tag mode. Values are medians. Jobs/s divides completed jobs by sequential enqueue and worker drain time. CPU and incremental PHP heap below cover those two phases. Redis queued memory is the total increase after enqueue. Retained memory is the increase after drain, including indexes, metrics and client buffers. Both are per job.""")
for tag in (False,True):
    D('')
    D('### '+('One monitored tag per job' if tag else 'No monitored tags'))
    D('')
    D('| Variant | KiB/job with read | Saved | Jobs/s (range) | PHP CPU µs/job | Redis CPU µs/job | PHP extra KiB/batch | Queued KiB/job | Retained KiB/job |')
    D('|---|---:|---:|---:|---:|---:|---:|---:|---:|')
    for c,label in names.items():
        r=f['catalog',65536,tag,c]
        D(f"| {label} | {r['resp_B']/1024:.1f} | {abs(r['resp_B_change_pct']):.1f}% | {r['jobs_s']:.0f} ({r['jobs_s_min']:.0f}–{r['jobs_s_max']:.0f}) | {r['php_us']:.0f} | {r['redis_us']:.0f} | {r['php_extra_B']/1024:.1f} | {r['redis_queued_B']/1024:.1f} | {r['redis_retained_B']/1024:.1f} |")
    D('')
    D('| Variant | Enqueue KiB | Drain KiB | Read KiB | To Redis KiB | From Redis KiB | Read PHP µs | CPU incl. read µs |')
    D('|---|---:|---:|---:|---:|---:|---:|---:|')
    for c,label in names.items():
        r=f['catalog',65536,tag,c]
        D('| '+label+' | '+' | '.join(f'{r[k]/1024:.1f}' for k in ('enqueue_B','drain_B','read_B','to_redis_B','from_redis_B'))+f" | {r['read_php_us']:.0f} | {r['full_cpu_us']:.0f} |")
D("""
The second table gives per-job measurements. The first three columns and the next two split the same bytes by phase and by direction. Do not sum both sets. Medians were calculated independently.

**Trade-offs.** For the untagged confirmation, Zstd reduced queue-phase PHP CPU 44.1%, Redis CPU 74.6%, queue-phase incremental PHP peak 18.9% and retained Redis memory 88.9%. Dashboard reads still return expanded JSON. PHP read CPU rose from 143 to 243 µs per job. Total measured PHP plus Redis CPU including the read fell 46.0%. LZ4 delivered the highest median throughput in that run and saved 88.8% of traffic. Throughput on the shared Boat host varied, so use a canary before setting worker counts.

## Bandwidth reduction across the matrix

All figures include one completed-job read. Each percentage compares with uncompressed stock Horizon at the same size and tag setting. The previous driver used Zstd level 3 on the queue and kept stock JSON dashboard storage. The current uncompressed option includes the new data structures, dashboard representation, script caching and metrics changes.
""")
for kind,tag in [('catalog',False),('catalog',True),('mixed',False),('opaque',False)]:
    D('### '+kind.capitalize()+(' with a monitored tag' if tag else ' without monitored tags'))
    D('')
    D('| Field | Previous driver | Binary, no codec | Zstd 3 | LZ4 |')
    D('|---|---:|---:|---:|---:|')
    for n,label in zip([256,1024,4096,16384,65536,262144,1048576],['256 B','1 KiB','4 KiB','16 KiB','64 KiB','256 KiB','1 MiB']):
        if (kind,n,tag,'stock') in t:
            D('| '+label+' | '+' | '.join(f"{-t[kind,n,tag,c]['resp_B_change_pct']:.1f}%" for c in ['prior','none','zstd','lz4'])+' |')
    D('')
D("""## Method and limits

- 360 matrix batches with 30,090 jobs plus 50 longer confirmation batches with 12,000 jobs. Fresh PHP processes, prebuilt data, five warmups, a separate replay for compression checks, dedicated Redis, and rotated order. The 1 KiB encoding threshold and 5% minimum saving were enabled. The input size is the length of one string field.
- Synthetic catalog fields contain varied product rows. Mixed fields interleave 128-byte catalog and pseudorandom Base64 segments. Opaque fields are pseudorandom Base64. These retain some compressibility and do not represent encrypted jobs. Encrypted object commands bypass compression. For 256-byte jobs the queued Redis memory increase can exceed stock. Small records also have proportionally larger metadata overhead.
- Laravel's worker handled every job through Testbench with Horizon listeners active. The handler checked order and field hashes. The dashboard phase fetched every completed job once through the repository in pages of 25, parsed the JSON and verified the original serialized command. Browser HTTP responses, supervisor polling, concurrent saturation and business logic were outside the benchmark.
- Redis INFO counters were corrected for meter traffic. PHP CPU is user plus system from getrusage. Redis CPU includes sampling and background work. PHP extra uses the larger phase peak over its own starting heap and excludes memory outside Zend. Redis memory deltas use used_memory. Raw peak_bytes is the lifetime high-water mark of the server. See TESTING.md for versions and reproduction.
- The CSV files include enqueue, drain, dashboard, both traffic directions, PHP heap, CPU, rates and ranges. The raw JSONL files contain all original batch counters. Positive change_pct means an increase relative to stock, so traffic savings appear as negative changes in CSV.
""")
Path('BENCHMARK.md').write_text('\n'.join(lines))
