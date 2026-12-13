"""Discrete-event simulator of Raft with a replicated key-value store.

Implements leader election, log replication, commit rules, crash/restart with
persistent term/vote/log, client request deduplication, and two election-timeout
policies: fixed (vanilla Raft) and adaptive (mean + k * stddev of observed
inter-arrival time of leader messages, clamped, then randomised).
All times are in milliseconds of simulated time.
"""
import heapq, itertools, math, random
from bisect import bisect_left, bisect_right
from collections import defaultdict, deque

HB = 50.0      # leader heartbeat interval
FLUSH = 1.0    # leader batching delay for client writes
MAXE = 100     # max entries per AppendEntries

CONDITIONS = {
    'low':     dict(base=5,  sigma=0.2, loss=0.00, ep_gap=None),
    'highlat': dict(base=50, sigma=0.2, loss=0.00, ep_gap=None),
    'jitter':  dict(base=20, sigma=0.6, loss=0.02, ep_gap=8000.0,
                    ep_len=(150, 400), ep_extra=(100, 250)),
    'lossy':   dict(base=10, sigma=0.3, loss=0.12, ep_gap=None),
}


def policy(name, k=4.0, tmin=100.0):
    if name == 'fixed150': return ('fixed', 150.0)
    if name == 'fixed500': return ('fixed', 500.0)
    if name == 'adaptive': return ('adaptive', k, tmin, 1000.0)
    raise ValueError(name)


def apply_cmd(kv, dedup, cmd):
    """State machine: PUT/GET with at-most-once semantics per client."""
    cid, seq, op, key, val = cmd
    d = dedup.get(cid)
    if d and seq <= d[0]:
        return d[1] if seq == d[0] else None
    if op == 'PUT':
        kv[key] = val
        res = 'ok'
    else:
        res = kv.get(key)
    dedup[cid] = (seq, res)
    return res


class Sim:
    def __init__(self, seed, n, cond, pol):
        self.rng = random.Random(seed)
        self.t = 0.0
        self.q = []
        self.c = itertools.count()
        self.n = n
        self.cond = CONDITIONS[cond]
        self.policy = pol
        self.elections = []              # (time, node, term)
        self.leaders = defaultdict(set)  # term -> leader ids
        self.committed = {}              # index -> entry (global witness)
        self.violations = []
        self.commit_time = {}            # term -> time leader committed its first entry
        self.history = []                # completed client ops
        self.clients = []
        self._episodes()
        self.nodes = [Node(self, i) for i in range(n)]

    def _episodes(self):
        c = self.cond
        self.ep = []
        if c['ep_gap']:
            t = self.rng.expovariate(1 / c['ep_gap'])
            while t < 400000:
                ln = self.rng.uniform(*c['ep_len'])
                self.ep.append((t, t + ln, self.rng.uniform(*c['ep_extra'])))
                t += ln + self.rng.expovariate(1 / c['ep_gap'])
        self.ep_starts = [e[0] for e in self.ep]

    def at(self, delay, fn, *args):
        heapq.heappush(self.q, (self.t + delay, next(self.c), fn, args))

    def run(self, until):
        q = self.q
        while q and q[0][0] <= until:
            self.t, _, fn, args = heapq.heappop(q)
            fn(*args)
        self.t = until

    def delay(self):
        c = self.cond
        d = c['base'] * math.exp(self.rng.gauss(0, c['sigma']))
        i = bisect_right(self.ep_starts, self.t) - 1
        if i >= 0 and self.t < self.ep[i][1]:
            d += self.ep[i][2]
        return d

    def send(self, src, dst, msg):
        if self.rng.random() < self.cond['loss']:
            return
        self.at(self.delay(), self.deliver, src, dst, msg)

    def deliver(self, src, dst, msg):
        if dst.up:
            dst.handle(src, msg)

    def record_commit(self, idx, e):
        old = self.committed.get(idx)
        if old is None:
            self.committed[idx] = e
        elif old != e:
            self.violations.append(('StateMachineSafety', idx))

    def leader(self):
        ls = [x for x in self.nodes if x.up and x.role == 'L']
        return max(ls, key=lambda x: x.term) if ls else None


class Node:
    def __init__(self, sim, i):
        self.sim, self.id, self.up = sim, i, True
        self.term, self.voted, self.log = 0, None, [(0, None)]  # persistent
        self.boot()

    def boot(self):
        self.role, self.commit, self.applied = 'F', 0, 0
        self.kv, self.dedup = {}, {}
        self.leader, self.gen, self.votes = None, 0, set()
        self.nxt, self.mat = {}, {}
        self.iv, self.s1, self.s2 = deque(), 0.0, 0.0
        self.last, self.first_idx, self.flush_on = None, None, False
        self.reset_timer()

    def crash(self):
        self.up = False
        self.gen += 1

    def restart(self):
        self.up = True
        self.boot()

    def tx(self, dst, msg):
        self.sim.send(self.id, dst, msg)

    # ---- election timeout policies -------------------------------------
    def add_iv(self, x):
        self.iv.append(x); self.s1 += x; self.s2 += x * x
        if len(self.iv) > 100:
            o = self.iv.popleft(); self.s1 -= o; self.s2 -= o * o

    def timeout(self):
        p = self.sim.policy
        if p[0] == 'fixed':
            base = p[1]
        else:
            base = 150.0
            m = len(self.iv)
            if m >= 5:
                mean = self.s1 / m
                sd = math.sqrt(max(0.0, self.s2 / m - mean * mean))
                base = min(max(mean + p[1] * sd, p[2]), p[3])
        return base * (1 + self.sim.rng.random())

    def reset_timer(self):
        self.gen += 1
        self.sim.at(self.timeout(), self.on_timeout, self.gen)

    def on_timeout(self, g):
        if not self.up or g != self.gen or self.role == 'L':
            return
        self.term += 1
        self.role, self.voted, self.votes = 'C', self.id, {self.id}
        self.leader, self.last = None, None
        self.sim.elections.append((self.sim.t, self.id, self.term))
        self.reset_timer()
        li, lt = len(self.log) - 1, self.log[-1][0]
        for j in self.sim.nodes:
            if j.id != self.id:
                self.tx(j, ('RV', self.term, self.id, li, lt))

    def step(self, term):
        self.term, self.voted = term, None
        if self.role != 'F':
            self.role = 'F'
            self.reset_timer()

    # ---- message handling ----------------------------------------------
    def handle(self, src, m):
        getattr(self, 'on_' + m[0])(src, m)

    def on_RV(self, src, m):
        _, term, cand, li, lt = m
        if term > self.term:
            self.step(term)
        ok = False
        if term == self.term and self.voted in (None, cand):
            if (lt, li) >= (self.log[-1][0], len(self.log) - 1):
                ok, self.voted = True, cand
                self.reset_timer()
        self.tx(self.sim.nodes[cand], ('RVR', self.term, ok, self.id))

    def on_RVR(self, src, m):
        _, term, ok, frm = m
        if term > self.term:
            return self.step(term)
        if self.role == 'C' and term == self.term and ok:
            self.votes.add(frm)
            if len(self.votes) * 2 > self.sim.n:
                self.lead()

    def lead(self):
        self.role, self.leader = 'L', self.id
        self.gen += 1
        self.sim.leaders[self.term].add(self.id)
        self.nxt = {j.id: len(self.log) for j in self.sim.nodes if j.id != self.id}
        self.mat = {j: 0 for j in self.nxt}
        self.log.append((self.term, None))          # no-op for the new term
        self.first_idx = len(self.log) - 1
        self.beat(self.term)

    def beat(self, term):
        if self.up and self.role == 'L' and self.term == term:
            self.replicate_all()
            self.sim.at(HB, self.beat, term)

    def replicate_all(self):
        for j in self.nxt:
            self.replicate(j)

    def replicate(self, j):
        ni = self.nxt[j]
        prev = ni - 1
        ents = self.log[ni:ni + MAXE]
        self.tx(self.sim.nodes[j], ('AE', self.term, self.id, prev, self.log[prev][0],
                                    ents, self.commit))
        self.nxt[j] = ni + len(ents)   # optimistic pipelining; a failed AE resets it

    def on_AE(self, src, m):
        _, term, lid, prev, pt, ents, lc = m
        node = self.sim.nodes[lid]
        if term < self.term:
            return self.tx(node, ('AER', self.term, False, 0, self.id))
        if term > self.term:
            self.step(term)
        self.role = 'F'
        t = self.sim.t
        if self.leader != lid:
            self.leader, self.last = lid, None
        if self.last is not None:
            self.add_iv(t - self.last)
        self.last = t
        self.reset_timer()
        if prev >= len(self.log) or self.log[prev][0] != pt:
            if prev >= len(self.log):
                hint = len(self.log)
            else:
                ct, hint = self.log[prev][0], prev
                while hint > 1 and self.log[hint - 1][0] == ct:
                    hint -= 1
            return self.tx(node, ('AER', self.term, False, hint, self.id))
        for k, e in enumerate(ents):
            idx = prev + 1 + k
            if idx < len(self.log):
                if self.log[idx][0] != e[0]:
                    del self.log[idx:]
                    self.log.append(e)
            else:
                self.log.append(e)
        match = prev + len(ents)
        if lc > self.commit:
            self.commit = max(self.commit, min(lc, match))
            self.apply()
        self.tx(node, ('AER', self.term, True, match, self.id))

    def on_AER(self, src, m):
        _, term, ok, x, frm = m
        if term > self.term:
            return self.step(term)
        if self.role != 'L' or term != self.term:
            return
        if ok:
            self.mat[frm] = max(self.mat[frm], x)
            self.nxt[frm] = max(self.nxt[frm], self.mat[frm] + 1)
            self.advance()
            if self.nxt[frm] < len(self.log):
                self.replicate(frm)
        else:
            self.nxt[frm] = max(self.mat[frm] + 1, min(x, self.nxt[frm] - 1), 1)
            self.replicate(frm)

    def advance(self):
        n = self.sim.n
        for N in range(len(self.log) - 1, self.commit, -1):
            if self.log[N][0] != self.term:
                break
            if 1 + sum(1 for v in self.mat.values() if v >= N) > n / 2:
                self.commit = N
                self.apply()
                break
        if (self.first_idx is not None and self.commit >= self.first_idx
                and self.term not in self.sim.commit_time):
            self.sim.commit_time[self.term] = self.sim.t

    def apply(self):
        while self.applied < self.commit:
            self.applied += 1
            e = self.log[self.applied]
            self.sim.record_commit(self.applied, e)
            if e[1] is None:
                continue
            res = apply_cmd(self.kv, self.dedup, e[1])
            if self.role == 'L':
                cid, seq = e[1][0], e[1][1]
                self.tx(self.sim.clients[cid], ('CRSP', seq, 'ok', res, self.applied))

    def on_CREQ(self, src, m):
        _, cid, seq, op, key, val = m
        if self.role != 'L':
            return self.tx(self.sim.clients[cid], ('CRSP', seq, 'nl', self.leader, 0))
        self.log.append((self.term, (cid, seq, op, key, val)))
        if not self.flush_on:
            self.flush_on = True
            self.sim.at(FLUSH, self.flush, self.term)

    def flush(self, term):
        self.flush_on = False
        if self.up and self.role == 'L' and self.term == term:
            self.replicate_all()


class Client:
    up = True

    def __init__(self, sim, i, think=0.0):
        self.sim, self.id, self.think = sim, i, think
        self.seq, self.target, self.gen, self.pending = 0, None, 0, None

    def next_op(self):
        s = self.sim
        self.seq += 1
        op = 'PUT' if s.rng.random() < 0.5 else 'GET'
        self.pending = [self.seq, op, s.rng.randrange(5),
                        (self.id, self.seq) if op == 'PUT' else None, s.t]
        self.send()

    def send(self):
        seq, op, key, val, _ = self.pending
        self.gen += 1
        tgt = self.target if self.target is not None else self.sim.rng.randrange(self.sim.n)
        self.sim.send(('c', self.id), self.sim.nodes[tgt], ('CREQ', self.id, seq, op, key, val))
        self.sim.at(400.0, self.on_timeout, self.gen)

    def on_timeout(self, g):
        if g == self.gen and self.pending:
            self.target = self.sim.rng.randrange(self.sim.n)
            self.send()

    def retry(self, g):
        if g == self.gen and self.pending:
            self.send()

    def handle(self, src, m):
        _, seq, st, x, idx = m
        if not self.pending or seq != self.pending[0]:
            return
        if st == 'nl':
            self.gen += 1
            self.target = x if x is not None else self.sim.rng.randrange(self.sim.n)
            self.sim.at(10.0, self.retry, self.gen)
        else:
            p = self.pending
            self.sim.history.append((self.id, p[0], p[1], p[2], p[3], p[4], self.sim.t, x))
            self.target, self.pending = src, None
            self.gen += 1
            if self.think:
                self.sim.at(self.think, self.next_op)
            else:
                self.next_op()


def start_clients(sim, count, think=0.0):
    for i in range(count):
        c = Client(sim, i, think)
        sim.clients.append(c)
        sim.at(sim.rng.random() * 5, c.next_op)


def verify(sim):
    """Check Raft safety and a linearizability witness for the client history."""
    v = list(sim.violations)
    for term, ls in sim.leaders.items():
        if len(ls) > 1:
            v.append(('ElectionSafety', term))
    com = sim.committed
    top = max(com) if com else 0
    if len(com) != top:
        v.append(('GapInCommittedLog',))
    kv, dd, first, res = {}, {}, {}, {}
    for i in range(1, top + 1):
        e = com.get(i)
        if e is None or e[1] is None:
            continue
        r = apply_cmd(kv, dd, e[1])
        k = (e[1][0], e[1][1])
        if k not in first:
            first[k], res[k] = i, r
    ops = []
    for (cid, seq, op, key, val, inv, comp, r) in sim.history:
        k = (cid, seq)
        if k not in first:
            v.append(('LostAckedWrite', k)); continue
        if res[k] != r:
            v.append(('WrongResult', k))
        ops.append((comp, inv, first[k]))
    ops.sort()
    comps = [o[0] for o in ops]
    pm, m = [], 0
    for o in ops:
        m = max(m, o[2]); pm.append(m)
    for comp, inv, fi in ops:
        j = bisect_left(comps, inv)
        if j > 0 and pm[j - 1] > fi:
            v.append(('RealTimeOrder', fi))
    return v
