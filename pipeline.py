"""Stream, deduplicate, and analyze the assessment feed (Python standard library)."""
import argparse
import csv
import json
import sqlite3
import time
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).parent
START = datetime(2026, 12, 7, tzinfo=timezone.utc)


def slot(ts):
    return int((datetime.fromisoformat(ts.replace('Z', '+00:00')) - START).total_seconds() // 300)


def ingest(db_path):
    db = sqlite3.connect(str(db_path))
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('CREATE TABLE IF NOT EXISTS readings (cell TEXT, slot INTEGER, seq INTEGER, bytes INTEGER, prb REAL, avail INTEGER, rrc INTEGER, PRIMARY KEY(cell,slot))')
    db.execute('DELETE FROM readings')
    batch = []
    n = 0
    t = time.perf_counter()
    with (ROOT / 'data/kpi_5min.csv').open(newline='') as f:
        for r in csv.DictReader(f):
            batch.append((r['cell_id'], slot(r['ts']), int(r['ingest_seq']), int(r['dl_bytes_total']), float(r['prb_util']) if r['prb_util'] else None, int(r['avail_sec']), int(r['rrc_conn'])))
            n += 1
            if len(batch) == 2000:
                write_batch(db, batch)
                batch.clear()
        if batch:
            write_batch(db, batch)
    clean = db.execute('SELECT COUNT(*) FROM readings').fetchone()[0]
    db.close()
    return n, clean, time.perf_counter()-t


def write_batch(db, batch):
    db.executemany('INSERT INTO readings VALUES (?,?,?,?,?,?,?) ON CONFLICT(cell,slot) DO UPDATE SET seq=excluded.seq, bytes=excluded.bytes, prb=excluded.prb, avail=excluded.avail, rrc=excluded.rrc WHERE excluded.seq > readings.seq', batch)
    db.commit()


def analyze_chunk(args):
    db_path, cell_ids, vendors, decom, min_down = args
    db = sqlite3.connect(str(db_path))
    out = []
    for cell in cell_ids:
        rows = db.execute('SELECT slot,bytes,prb,avail,rrc FROM readings WHERE cell=? ORDER BY slot', (cell,)).fetchall()
        previous = None
        traffic = 0
        day_traffic = [0, 0]
        prb_sum = 0.0
        prb_n = 0
        downs = []
        series = []
        traffic_by_slot = {}
        for s, counter, prb, avail, rrc in rows:
            delta = 0 if previous is None else counter-previous if counter >= previous else counter
            previous = counter
            traffic += delta
            day_traffic[0 if s < 288 else 1] += delta
            traffic_by_slot[s] = delta
            if prb is not None:
                prb_sum += prb * (100 if vendors[cell] == 'CHARLIE' else 1)
                prb_n += 1
            if avail == 0:
                downs.append(s)
            series.append([s, avail, round(delta/1e9, 5), rrc])
        incidents = []
        if downs:
            a = b = downs[0]
            for s in downs[1:]:
                if s == b+1:
                    b = s
                else:
                    if b-a+1 >= min_down: incidents.append([a,b+1])
                    a = b = s
            if b-a+1 >= min_down: incidents.append([a,b+1])
        out.append(dict(cell=cell, traffic=traffic, day_traffic=day_traffic, prb_sum=prb_sum, prb_n=prb_n, incidents=incidents, series=series))
    db.close()
    return out


def ingest_late(db_path):
    if not db_path.exists():
        raise SystemExit('Run the baseline pipeline first so the existing SQLite store can be updated.')
    db = sqlite3.connect(str(db_path))
    before = db.execute('SELECT COUNT(*) FROM readings').fetchone()[0]
    batch = []
    n = 0
    with (ROOT/'data/kpi_late.csv').open(newline='') as f:
        for r in csv.DictReader(f):
            batch.append((r['cell_id'],slot(r['ts']),int(r['ingest_seq']),int(r['dl_bytes_total']),float(r['prb_util']) if r['prb_util'] else None,int(r['avail_sec']),int(r['rrc_conn'])))
            n += 1
            if len(batch) == 2000:
                write_batch(db,batch)
                batch.clear()
        if batch: write_batch(db,batch)
    after = db.execute('SELECT COUNT(*) FROM readings').fetchone()[0]
    db.close()
    return n, after-before, after


def run(workers, change=False):
    db_path = ROOT / 'readings.sqlite3'
    if change:
        late_rows, gap_fills, clean = ingest_late(db_path)
        raw, seconds = None, None
    else:
        raw, clean, seconds = ingest(db_path)
        late_rows, gap_fills = 0, 0
    cells = list(csv.DictReader((ROOT/'data/cells.csv').open()))
    vendors = {c['cell_id']:c['vendor'] for c in cells}
    decom = {c['cell_id']:c['decommissioned_at'] for c in cells}
    chunks = [[c['cell_id'] for i,c in enumerate(cells) if i % workers == w] for w in range(workers)]
    t = time.perf_counter()
    with ProcessPoolExecutor(max_workers=workers) as pool:
        analyzed = [x for group in pool.map(analyze_chunk, [(db_path, chunk, vendors, decom, 3 if change else 2) for chunk in chunks]) for x in group]
    analyze_seconds = time.perf_counter()-t
    site_for = {c['cell_id']:c['site_id'] for c in cells}
    by_site = defaultdict(list)
    for c in analyzed:
        for a,b in c['incidents']:
            by_site[site_for[c['cell']]].append((a,b,c['cell']))
    merged = []
    for site, spans in by_site.items():
        current = None
        for a,b,cell in sorted(spans):
            if current and a < current['end']:
                current['end'] = max(current['end'],b)
                current['cells'].append(cell)
            else:
                current = {'site':site,'start':a,'end':b,'cells':[cell]}
                merged.append(current)
    windows = defaultdict(list)
    for r in csv.DictReader((ROOT/'data/maintenance.csv').open()):
        def ist_slot(x):
            dt = datetime.strptime(x,'%Y-%m-%d %H:%M').replace(tzinfo=timezone(timedelta(hours=5,minutes=30)))
            return int((dt.astimezone(timezone.utc)-START).total_seconds()//300)
        windows[r['site_id']].append((ist_slot(r['start_ist']),ist_slot(r['end_ist']),r['ticket']))
    for inc in merged:
        inc['planned'] = any(a <= inc['start'] and inc['end'] <= b for a,b,_ in windows[inc['site']])
    sleeping = []
    for c in analyzed:
        values = {s:(avail,traffic,rrc) for s,avail,traffic,rrc in c['series']}
        streaks = []
        streak = []
        for s in range(288):
            prior = values.get(s)
            today = values.get(s+288)
            suspicious = (prior is not None and today is not None and prior[1] >= 0.01
                          and today[0] > 0 and today[1] < max(0.0001,prior[1]*0.05))
            if suspicious:
                streak.append((s+288,prior[1],today[1]))
            elif streak:
                streaks.append(streak)
                streak = []
        if streak: streaks.append(streak)
        best = max(streaks,key=len,default=[])
        if len(best) >= 6:
            sleeping.append({'cell':c['cell'],'start':best[0][0],'end':best[-1][0]+1,
                             'intervals':len(best),'prior_gb':round(sum(v[1] for v in best),2),
                             'current_gb':round(sum(v[2] for v in best),5)})
    sleeping.sort(key=lambda x:-x['prior_gb'])
    results = {'A1':clean,'A2':round(sum(c['traffic'] for c in analyzed)/1e9,2),'A3':sum(not x['planned'] for x in merged),
               'A4':round(sum(c['prb_sum'] for c in analyzed)/sum(c['prb_n'] for c in analyzed),2),
               'day_traffic_gb':[sum(c['day_traffic'][i] for c in analyzed)/1e9 for i in (0,1)],
               'A5':[x['cell'] for x in sleeping], 'sleeping':sleeping,
               'raw_rows':raw,'duplicates':raw-clean if raw is not None else None,'late_rows':late_rows,'gap_fills':gap_fills,
               'ingest_seconds':round(seconds,3) if seconds is not None else None,'analysis_seconds':round(analyze_seconds,3),
               'rows_per_second':round(raw/(seconds+analyze_seconds)) if raw is not None else None,
               'workers':workers,'incidents':merged,'cells':analyzed}
    if change:
        results['A6'],results['A7'] = results['A2'],results['A3']
    (ROOT/('results_after_change.json' if change else 'results.json')).write_text(json.dumps(results))
    print(json.dumps({k:v for k,v in results.items() if k not in ('incidents','cells')},indent=2))


if __name__ == '__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--workers',type=int,default=4)
    p.add_argument('--change',action='store_true',help='Apply kpi_late.csv to the existing store and use the new three-interval incident rule')
    args=p.parse_args()
    run(args.workers,args.change)
