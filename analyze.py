"""Summarise results: means, 95% CIs, Mann-Whitney U vs fixed150, and figures."""
import csv, math, os, statistics as st
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt
from scipy.stats import mannwhitneyu, t as tdist

R = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'results')
F = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'figures'); os.makedirs(F, exist_ok=True)
CONDS = ['low', 'highlat', 'jitter', 'lossy']
NAMES = {'low': 'Low latency', 'highlat': 'High latency', 'jitter': 'Jitter + episodes', 'lossy': 'Lossy (12%)'}
POLS = ['fixed150', 'fixed500', 'adaptive']
COL = {'fixed150': '#9CA3AF', 'fixed500': '#6B7280', 'adaptive': '#1B998B'}
LAB = {'fixed150': 'Fixed 150-300 ms', 'fixed500': 'Fixed 500-1000 ms', 'adaptive': 'Adaptive'}


def load(name):
    return [dict(r) for r in csv.DictReader(open(os.path.join(R, name + '.csv')))]


def vals(rows, c, n, p, key):
    return [float(r[key]) for r in rows if r['cond'] == c and int(r['n']) == n and r['policy'] == p]


def ci(x):
    m = st.fmean(x)
    if len(x) < 2: return m, 0.0
    return m, tdist.ppf(0.975, len(x) - 1) * st.stdev(x) / math.sqrt(len(x))


def table(rows, key, name):
    out = []
    for c in CONDS:
        for n in (3, 5, 7):
            base = vals(rows, c, n, 'fixed150', key)
            for p in POLS:
                x = vals(rows, c, n, p, key)
                m, h = ci(x)
                pv = ''
                if p != 'fixed150':
                    try: pv = mannwhitneyu(x, base, alternative='two-sided').pvalue
                    except ValueError: pv = 1.0
                out.append(dict(cond=c, n=n, policy=p, mean=round(m, 2), ci95=round(h, 2),
                                median=round(st.median(x), 2), p_vs_fixed150=('' if pv == '' else float('%.3g' % pv))))
    with open(os.path.join(R, 'summary_' + name + '.csv'), 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(out[0])); w.writeheader(); w.writerows(out)
    return out


def bars(out, ylabel, title, fn):
    fig, axs = plt.subplots(1, 3, figsize=(11, 3.4), sharey=False)
    for ax, n in zip(axs, (3, 5, 7)):
        for i, p in enumerate(POLS):
            ms = [next(o for o in out if o['cond'] == c and o['n'] == n and o['policy'] == p) for c in CONDS]
            ax.bar([j + (i - 1) * 0.27 for j in range(4)], [o['mean'] for o in ms], 0.27,
                   yerr=[o['ci95'] for o in ms], color=COL[p], label=LAB[p], capsize=2, error_kw=dict(lw=0.8))
        ax.set_xticks(range(4)); ax.set_xticklabels(['low', 'high lat', 'jitter', 'lossy'], fontsize=8)
        ax.set_title(f'{n} nodes', fontsize=10); ax.spines[['top', 'right']].set_visible(False)
    axs[0].set_ylabel(ylabel); axs[0].legend(fontsize=7, frameon=False)
    fig.suptitle(title, fontsize=11); fig.tight_layout(); fig.savefig(os.path.join(F, fn), dpi=180); plt.close(fig)


fo = table(load('failover'), 'failover_ms', 'failover')
sp = table(load('spurious'), 'spurious', 'spurious')
tp = table(load('throughput'), 'ops_per_s', 'throughput')
tl = table(load('throughput'), 'p95_ms', 'p95latency')
bars(fo, 'Failover time (ms)', 'Failover time after leader crash (mean, 95% CI, 20 trials)', 'fig_failover.png')
bars(sp, 'Spurious elections per 60 s', 'Spurious elections in 60 s with a healthy leader (mean, 95% CI)', 'fig_spurious.png')
fig, axs = plt.subplots(1, 4, figsize=(11, 2.9))
for ax, c in zip(axs, CONDS):
    for p in ('fixed150', 'adaptive'):
        ms = [next(o for o in tp if o['cond'] == c and o['n'] == n and o['policy'] == p) for n in (3, 5, 7)]
        ax.errorbar([3, 5, 7], [o['mean'] for o in ms], yerr=[o['ci95'] for o in ms], marker='o', color=COL[p], label=LAB[p], capsize=2)
    ax.set_title(NAMES[c], fontsize=9); ax.set_xticks([3, 5, 7]); ax.set_xlabel('nodes', fontsize=8)
    ax.spines[['top', 'right']].set_visible(False)
axs[0].set_ylabel('Throughput (ops/s)'); axs[0].legend(fontsize=7, frameon=False)
fig.tight_layout(); fig.savefig(os.path.join(F, 'fig_throughput.png'), dpi=180); plt.close(fig)

for name, out in (('FAILOVER ms', fo), ('SPURIOUS /60s', sp), ('THROUGHPUT ops/s', tp), ('P95 ms', tl)):
    print('==', name)
    for c in CONDS:
        for n in (3, 5, 7):
            print(f'{c:8s} n={n} ' + ' | '.join(
                f"{p[:5]} {o['mean']:8.1f}±{o['ci95']:<6.1f}" + (f" p={o['p_vs_fixed150']:.2g}" if o['p_vs_fixed150'] != '' else '       ')
                for p in POLS for o in [next(o for o in out if o['cond'] == c and o['n'] == n and o['policy'] == p)]))
