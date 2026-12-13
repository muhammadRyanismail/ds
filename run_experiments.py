"""Experiment driver. Usage: python run_experiments.py <stage>
stages: tune | failover | spurious | throughput | stress
Results are written to results/<stage>.csv (stage 'tune' also writes chosen_params.json)."""
import csv, json, os, statistics, sys, random
from raft_sim import *

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'results')
CONDS = ['low', 'highlat', 'jitter', 'lossy']
SIZES = [3, 5, 7]
POLS = ['fixed150', 'fixed500', 'adaptive']


def load_params():
    p = os.path.join(OUT, 'chosen_params.json')
    return json.load(open(p)) if os.path.exists(p) else dict(k=4.0, tmin=100.0)


def pol_of(name, prm):
    return policy(name, prm['k'], prm['tmin'])


def wait_leader(sim, limit=30000):
    while sim.t < limit:
        sim.run(sim.t + 10)
        if sim.leader():
            return sim.t
    return sim.t


def run_failover(seed, n, cond, pol):
    sim = Sim(seed, n, cond, pol)
    t0 = wait_leader(sim)
    start_clients(sim, 3, think=30.0)
    sim.run(t0 + 6000)
    while not sim.leader():          # an election may be in progress at this instant
        sim.run(sim.t + 10)
    ldr = sim.leader()
    ct, old = sim.t, ldr.term
    ldr.crash(); sim.at(2500, ldr.restart)
    sim.run(ct + 10000)
    ts = [t for term, t in sim.commit_time.items() if term > old]
    fo = min(ts) - ct if ts else 10000.0
    return dict(failover_ms=round(fo, 2), censored=int(not ts), violations=len(verify(sim)),
                acked_ops=len(sim.history))


def run_spurious(seed, n, cond, pol, dur=60000):
    sim = Sim(seed, n, cond, pol)
    t0 = wait_leader(sim)
    a, b = t0 + 5000, t0 + 5000 + dur
    sim.run(b)
    cnt = sum(1 for (t, _, _) in sim.elections if a <= t < b)
    return dict(spurious=cnt, violations=len(verify(sim)))


def run_throughput(seed, n, cond, pol, ncl=10, dur=3000):
    sim = Sim(seed, n, cond, pol)
    t0 = wait_leader(sim)
    start_clients(sim, ncl)
    a, b = t0 + 1000, t0 + 1000 + dur
    sim.run(b)
    lat = sorted(c - i for (_, _, _, _, _, i, c, _) in sim.history if a <= c < b)
    if not lat:
        return dict(ops_per_s=0.0, p95_ms=float('nan'), violations=len(verify(sim)))
    return dict(ops_per_s=round(len(lat) / dur * 1000, 1),
                p95_ms=round(lat[int(0.95 * (len(lat) - 1))], 2), violations=len(verify(sim)))


def run_stress(seed, n, cond, pol, dur=20000):
    sim = Sim(seed, n, cond, pol)
    t0 = wait_leader(sim)
    start_clients(sim, 3, think=30.0)

    def chaos():
        down = [x for x in sim.nodes if not x.up]
        ups = [x for x in sim.nodes if x.up]
        if len(down) < (n - 1) // 2 and sim.rng.random() < 0.7:
            v = sim.rng.choice(ups); v.crash()
            sim.at(sim.rng.uniform(400, 2000), v.restart)
        sim.at(sim.rng.uniform(500, 2000), chaos)
    sim.at(500, chaos)
    sim.run(t0 + dur)
    return dict(violations=len(verify(sim)), acked_ops=len(sim.history),
                elections=len(sim.elections), committed_entries=len(sim.committed))


def write(name, rows):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, name + '.csv'), 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(dict.fromkeys(k for r in rows for k in r)))
        w.writeheader(); w.writerows(rows)


def grid(fn, trials, seedbase, prm, sizes=SIZES, conds=CONDS, pols=POLS):
    rows = []
    for ci, c in enumerate(conds):
        for n in sizes:
            for pn in pols:
                for t in range(trials):
                    seed = seedbase + 100000 * (CONDS.index(c) + 1) + 1000 * n + t
                    rows.append(dict(cond=c, n=n, policy=pn, trial=t, **fn(seed, n, c, pol_of(pn, prm))))
    return rows


def tune():
    base = dict(k=4.0, tmin=100.0)
    confs = [('fixed150', 0, 0)] + [('adaptive', k, tm) for k in (2, 4, 6, 8) for tm in (100.0, 150.0)]
    rows = []
    for (pn, k, tm) in confs:
        for c in ('low', 'jitter', 'lossy'):
            pol = policy(pn, k, tm) if pn == 'adaptive' else policy(pn)
            fo = [run_failover(900000 + 1000 * i + 7, 5, c, pol)['failover_ms'] for i in range(15)]
            sp = [run_spurious(950000 + 1000 * i + 7, 5, c, pol)['spurious'] for i in range(15)]
            rows.append(dict(policy=pn, k=k, tmin=tm, cond=c,
                             failover_mean=round(statistics.fmean(fo), 1), spurious_mean=round(statistics.fmean(sp), 2)))
    ref = {r['cond']: r for r in rows if r['policy'] == 'fixed150'}
    best, bs = None, 1e9
    for (pn, k, tm) in confs[1:]:
        rs = [r for r in rows if r['policy'] == 'adaptive' and r['k'] == k and r['tmin'] == tm]
        sc = statistics.fmean(r['failover_mean'] / ref[r['cond']]['failover_mean'] +
                              (r['spurious_mean'] + 1) / (ref[r['cond']]['spurious_mean'] + 1) for r in rs)
        for r in rs:
            r['score'] = round(sc, 3)
        if sc < bs:
            bs, best = sc, dict(k=k, tmin=tm)
    write('tuning', rows)
    json.dump(best, open(os.path.join(OUT, 'chosen_params.json'), 'w'))
    print('chosen', best, 'score', round(bs, 3))


if __name__ == '__main__':
    st = sys.argv[1]
    if st == 'tune':
        tune()
    else:
        prm = load_params()
        cl = sys.argv[2].split(',') if len(sys.argv) > 2 else CONDS   # optional: run a subset of conditions
        sfx = '' if len(sys.argv) <= 2 else '_' + sys.argv[2].replace(',', '_')
        if st == 'failover': write(st + sfx, grid(run_failover, 20, 0, prm, conds=cl))
        elif st == 'spurious': write(st + sfx, grid(run_spurious, 20, 0, prm, conds=cl))
        elif st == 'throughput': write(st + sfx, grid(run_throughput, 8, 0, prm, conds=cl))
        elif st == 'stress': write(st + sfx, grid(run_stress, 3, 0, prm, conds=cl))
        print('done', st, prm)
