#!/usr/bin/env python3
"""Create the standalone queue benchmark explorer. Requires only Python 3."""
import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median


def aggregate(source):
    groups = defaultdict(list)
    for line in source:
        if not line.strip():
            continue
        row = json.loads(line)
        if row['codec'] not in ('stock', 'prior', 'none', 'zstd', 'lz4'):
            continue
        push, pop, n = row['enqueue'], row['drain'], row['n']
        phases = (push, pop)
        read = row['dashboard']
        php = sum(p['php_cpu_us'] for p in phases)
        redis = sum(p['redis']['cpu_us'] for p in phases)
        key = row['kind'] + ('-tag' if row['monitored'] else ''), row['size'], row['codec']
        groups[key].append(dict(
            n=n,
            wire=sum(p['redis']['total_bytes'] for p in phases) / n,
            read=read['redis']['total_bytes'] / n,
            readtime=read['elapsed_us'] / n,
            readcpu=(read['php_cpu_us'] + read['redis']['cpu_us']) / n,
            retained=row['redis_retained_delta'] / n,
            speed=n * 1e6 / sum(p['elapsed_us'] for p in phases),
            cpu=(php + redis) / n,
            php=php / n,
            redis=redis / n,
            queue=push['redis']['memory_delta_bytes'] / n,
            peak=max(p['php_extra_bytes'] for p in phases),
            accepted=row['compressed'] / n,
        ))

    result = {}
    for (kind, size, codec), runs in groups.items():
        point = result.setdefault(kind, {}).setdefault(size, {})
        metrics = {k: median(run[k] for run in runs) for k in runs[0]}
        point[codec] = dict(metrics, pairs=[[r['wire'], r['read']] for r in runs])
    if not result:
        raise ValueError('No comparable runs')
    return result


PAGE = """<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Horizon · Queue and dashboard traffic</title>
<style>
*{box-sizing:border-box}
:root{--ink:#162c36;--muted:#52666f;--line:#dce5e7;--stock:#667985;--prior:#1765a2;--none:#a34612;--zstd:#007769;--lz4:#5644ba}
body{margin:0;background:#f4f6f8;color:var(--ink);font:15px/1.5 system-ui,sans-serif;font-variant-numeric:tabular-nums}
main{width:min(1080px,94%);margin:36px auto}h1,h2,p{margin:0}h1{font-size:clamp(26px,4vw,40px);letter-spacing:-.045em}
h2{font-size:18px;letter-spacing:-.02em}p,small,summary{color:var(--muted)}small{font-size:13px}
.brand{letter-spacing:.13em;color:var(--zstd);font-size:12px;font-weight:800}
section{background:white;border:1px solid var(--line);border-radius:16px;padding:20px;margin:16px 0}
.flex,.controls{display:flex;align-items:center;gap:12px;flex-wrap:wrap;justify-content:space-between}
.controls{margin-top:22px}.controls label{flex:1;min-width:124px}
label{font-size:13px;font-weight:600}select,input{display:block;width:100%;margin-top:6px;color:var(--ink);font:inherit;background:white;border:1px solid #becbd0;padding:9px;border-radius:8px;accent-color:var(--zstd)}
input[type=range]{padding:0;margin:16px 0 12px}
.grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:14px;margin-top:16px}
.card{background:#f1f9f7;padding:16px;border-radius:10px;color:var(--zstd)}
.card:first-child{background:#f4f6f8;color:var(--ink)}
.card:last-child{background:#f5f4fe;color:var(--lz4)}
.big{font-size:clamp(21px,2.6vw,32px);overflow-wrap:anywhere;letter-spacing:-.04em;font-weight:700}
.scroll{overflow:auto}table{border-collapse:collapse;width:100%;text-align:right;font-size:14px}
th,td{padding:7px 10px;border-bottom:1px solid var(--line);white-space:nowrap}
th:first-child,td:first-child{text-align:left;padding-left:0;position:sticky;left:0;background:white;box-shadow:1px 0 var(--line)}
td small{display:inline-block;font-size:12px;margin-left:6px;min-width:49px}.focus{background:#edf8f5;font-weight:700}th small{font-weight:400}
.dot{display:inline-block;width:10px;height:10px;margin-right:5px;border-radius:3px}
.legend{display:flex;flex-wrap:wrap;gap:6px 16px;margin-top:10px;font-size:13px}
#bars{display:grid;grid-auto-flow:column;grid-auto-columns:minmax(92px,1fr);padding:16px 0 8px}
button{font:inherit;color:inherit;cursor:pointer;background:none;border:1px solid transparent;border-radius:8px;padding:8px;font-size:13px}
button:hover{background:#f5f8f8}button[aria-pressed=true]{border-color:var(--zstd);background:#edf8f5}
.plot{height:134px;display:flex;align-items:flex-end;justify-content:center;gap:4px;border-bottom:1px solid #bfcbd1;margin-bottom:7px}
.plot i{display:block;width:16%;border-radius:3px 3px 0 0}
button span{display:block;font-weight:600}summary{cursor:pointer;font-weight:600}details p{margin:10px 0}
@media(max-width:780px){section{padding:14px}.grid{grid-template-columns:1fr}.controls label{min-width:42%}main{margin:18px auto}th small,td small{display:block}td small{margin-left:0}table{font-size:13px}}
@media(max-width:540px){.controls label{min-width:100%}}
</style>
<main>
<div class="brand">LARAVEL HORIZON &nbsp; / &nbsp; BOAT BENCHMARK</div>
<h1>Queue and dashboard traffic</h1>
<p>Compare stock Horizon with binary ID queues. Every run enqueues synthetic jobs, processes them, then reads every completed job once.</p>
<div class="controls">
<label>Job data and monitoring<select id="kind"><option value="catalog">Catalog · no tags</option><option value="mixed">Mixed · no tags</option><option value="opaque">Opaque · no tags</option><option value="catalog-tag">Catalog · one monitored tag</option></select></label>
<label>Field size<select id="size"></select></label>
<label>Compare with stock<select id="codec">
<option value="zstd">ID + dashboard · Zstd 3</option><option value="lz4">ID + dashboard · LZ4</option>
<option value="none">ID + dashboard · raw</option><option value="prior">ID only · Zstd 3</option></select></label>
</div>
<section>
<h2>Potential cross-AZ savings</h2>
<p>Set the share of baseline traffic that matches this case. Other traffic stays unchanged.</p>
<div class="controls">
<label>Stock traffic (TB)<input type="number" min="0" step="any" id="tb" value="10"></label>
<label>Matching traffic &nbsp; <output id="fraction"></output><input type="range" id="share" value="50" min="0" max="100"></label>
<label>Dashboard reads per job<input type="number" min="0" step="any" id="reads" value="1"></label>
</div>
<div class="grid" id="savings" aria-live="polite"></div>
<small>Illustrative scenario. One read means fetching each completed job once. Other read rates scale the measured read bytes linearly. Redis protocol bytes exclude replication and transport overhead.</small>
</section>
<section>
<div class="flex"><h2>By field size</h2><label>Compare<select id="metric"></select></label></div>
<div class="legend" id="legend"></div>
<div class="scroll"><div id="bars"></div></div>
<small id="guide"></small>
</section>
<section>
<div class="flex"><h2 id="heading"></h2><small id="count"></small></div>
<p><small>Stock uses the original queue and dashboard. “ID only” uses a Zstd level 3 queue with the stock Horizon dashboard. The last three variants store binary payloads in both the queue and dashboard. Raw disables compression.</small></p>
<div class="scroll"><table><thead id="head"></thead><tbody id="rows"></tbody></table></div>
<small>Percentages compare each variant with stock. Higher jobs/s is better. Lower costs are better. The selected read rate affects modeled traffic and savings only.</small>
</section>
<details><summary>How to read these measurements</summary>
<p>Sizes describe a single string in a job. Catalog uses synthetic product rows. Mixed alternates 128-byte slices of catalog and pseudorandom base64. Opaque uses only pseudorandom base64. Monitored jobs share one tag.</p>
<p>Each figure is a median across runs from the main matrix. Modeled traffic adds enqueue bytes, worker drain bytes and the selected number of dashboard reads in each run before taking the median. Both directions count. The savings estimate multiplies baseline TB by matching share and measured traffic reduction.</p>
<p>Throughput divides job count by enqueue plus drain time. Queue CPU sums PHP and Redis user and system time. PHP peak extra is the larger of the two phase peaks over their respective starting allocations. Redis memory changes are measured against the pre-enqueue baseline. Retained memory includes Horizon history after drain. These local runs do not predict production throughput.</p>
<p>Dashboard reads use Horizon’s job repository, in pages of 25. Read time and CPU include JSON decoding and command verification. Time is averaged over jobs in a batch. Read CPU combines PHP and Redis.</p>
<p>Acceptance measures the fraction of queue bodies stored compressed during a separate replay. Codecs are PhpRedis Zstd level 3 and raw LZ4 blocks. A serialized body must reach 1,024 bytes and the frame must save at least 5%.</p></details>
</main>
<script>
const data=__DATA__;
const $=id=>document.getElementById(id);
const codecs={stock:'Stock',prior:'ID only',none:'Raw',zstd:'Zstd 3',lz4:'LZ4'};
const keys=Object.keys(codecs);
const metrics={
  total:['Modeled traffic','KiB/job',1024],
  wire:['Enqueue + drain','KiB/job',1024],
  read:['Dashboard traffic','KiB/read',1024],
  speed:['Throughput','jobs/s',1],
  cpu:['Queue CPU','µs/job',1],
  php:['PHP CPU','µs/job',1],
  redis:['Redis CPU','µs/job',1],
  queue:['Redis after enqueue','KiB/job',1024],
  retained:['Redis retained','KiB/job',1024],
  peak:['PHP peak extra','KiB/batch',1024],
  readtime:['Read time','µs/read',1],
  readcpu:['Read CPU','µs/read',1],
  accepted:['Acceptance','%',0.01]
};
const fmt=(n,d=2)=>n.toLocaleString('en-US',{maximumFractionDigits:d});
const sizeName=n=>n<1024?n+' B':n<1048576?n/1024+' KiB':n/1048576+' MiB';
const delta=(v,b)=>b<=0?'—':Math.abs(v/b-1)<0.0005?'0%':(v>b?'+':'')+fmt(100*(v/b-1),1)+'%';
const title=k=>'<b><i class="dot" style="background:var(--'+k+')"></i>'+codecs[k]+'</b>';
$('legend').innerHTML=keys.map(title).join('');
for(const [k,[label,unit]] of Object.entries(metrics)) $('metric').add(new Option(label+' ('+unit+')',k));
let series;
function selectSeries(){
  const previous=+$('size').value||65536;
  series=data[$('kind').value]||{};
  $('size').replaceChildren();
  for(const size of Object.keys(series)){
    if(keys.every(k=>series[size][k])) $('size').add(new Option(sizeName(size),size,false,+size===previous));
  }
  if(+$('size').value!==previous && series[65536] && keys.every(k=>series[65536][k])) $('size').value='65536';
  model();
}
function model(){
  const reads=Math.max(0,+$('reads').value);
  for(const size of Array.from($('size').options,o=>o.value)){
    for(const point of Object.values(series[size])){
      const totals=point.pairs.map(([queue,read])=>queue+reads*read).sort((a,b)=>a-b);
      point.total=(totals[Math.floor((totals.length-1)/2)]+totals[Math.floor(totals.length/2)])/2;
    }
  }
  render();
}
function updateSavings(){
  const batch=series[$('size').value], total=Math.max(0,+$('tb').value), share=+$('share').value;
  const codec=$('codec').value;
  $('fraction').value=share+'%';
  if(!batch){$('savings').innerHTML='No complete comparisons available.';return}
  const reduction=1-batch[codec].total/batch.stock.total;
  const saved=total*(share/100)*reduction;
  const card=(caption,value,note)=>`<div class="card"><b>${caption}</b><div class="big">${value}</div><p>${note}</p></div>`;
  $('savings').innerHTML=card('Stock Horizon',fmt(batch.stock.total/1024)+' KiB/job','Matching traffic before changes')+
    card(codecs[codec],fmt(batch[codec].total/1024)+' KiB/job',fmt(Math.abs(reduction)*100)+'% '+(reduction<0?'more':'less')+' on matching jobs')+
    card(saved<0?'Added traffic':'Traffic saved',fmt(Math.abs(saved),3)+' TB',fmt(total-saved,3)+' TB remaining');
}
function render(){
  updateSavings();
  const size=$('size').value, batch=series[size], metric=$('metric').value, codec=$('codec').value;
  const [label,unit,scale]=metrics[metric];
  const sizes=Array.from($('size').options,o=>o.value);
  const absolute=metric==='accepted'||sizes.some(s=>keys.some(k=>series[s][k][metric]<=0));
  const ratio=(s,k)=>series[s][k][metric]/(absolute?1:series[s].stock[metric]);
  const max=Math.max(1,...sizes.flatMap(s=>keys.map(k=>ratio(s,k))));
  $('bars').replaceChildren();
  for(const s of sizes){
    const b=document.createElement('button');
    b.setAttribute('aria-pressed',String(s===size));
    b.title=keys.map(k=>codecs[k]+' '+fmt(series[s][k][metric]/scale)+' '+unit).join(' · ');
    const caption=absolute?fmt(series[s][codec][metric]/scale)+' '+unit:delta(ratio(s,codec),1);
    b.innerHTML='<div class="plot">'+keys.map(k=>`<i style="height:${100*Math.max(0,ratio(s,k))/max}%;background:var(--${k})"></i>`).join('')+
      `</div><b>${sizeName(s)}</b><span style="color:var(--${codec})">${caption}</span>`;
    b.onclick=()=>{$('size').value=s;render();$('bars').children[sizes.indexOf(s)].focus({preventScroll:true})};
    $('bars').append(b);
  }
  $('guide').textContent=(absolute?'Bars show positive values. Labels show '+codecs[codec]+'.':'Bars are relative to stock at each size. Labels show the change for '+codecs[codec]+'.')+' Select a size for details.';
  $('heading').textContent=batch?sizeName(size)+' field':'No complete comparison';
  const counts=keys.map(k=>batch?.[k]?.pairs.length);
  $('count').textContent=batch?batch.stock.n+' jobs/run · '+(new Set(counts).size===1?counts[0]+' runs per variant':counts.join(' / ')+' runs in column order'):'';
  const style=k=>k===codec?' class="focus"':'';
  $('head').innerHTML='<tr><th>Metric</th>'+keys.map(k=>`<th${style(k)}>${title(k)}</th>`).join('')+'</tr>';
  $('rows').innerHTML=batch?Object.entries(metrics).map(([m,[title,u,f]])=>
    `<tr><th>${title} <small>${u}</small></th>`+keys.map(k=>{
      const value=batch[k][m];
      const change=k!=='stock' && m!=='accepted'?'<small>'+delta(value,batch.stock[m])+'</small>':'';
      return `<td${style(k)}>${fmt(value/f,m==='speed'?1:2)}${change}</td>`;
    }).join('')+'</tr>').join(''):'';
}
$('kind').onchange=selectSeries;
$('reads').oninput=model;
$('metric').onchange=$('size').onchange=$('codec').onchange=render;
$('share').oninput=$('tb').oninput=updateSavings;
selectSeries();
</script></html>"""


if __name__ == '__main__':
    source, destination = sys.argv[1:]
    with Path(source).open(encoding='utf-8') as stream:
        payload = json.dumps(aggregate(stream), allow_nan=False, separators=(',', ':'))
    Path(destination).write_text(PAGE.replace('__DATA__', payload.replace('<', '\\u003c')), encoding='utf-8')
