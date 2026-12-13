# Raft KV Store with Adaptive Election Timeouts (COMP6705001)

Discrete-event simulator of Raft (election, log replication, crash recovery) with a replicated
key-value store, fixed and adaptive election-timeout policies, and automatic safety checking.

## Files
- `raft_sim.py`        Raft nodes, simulated network, clients, safety/linearizability checker
- `run_experiments.py` experiment driver (tune, failover, spurious, throughput, stress)
- `analyze.py`         summary tables, Mann-Whitney tests, figures
- `results/`           raw per-run CSVs, summary CSVs, chosen parameters (k, Tmin)
- `figures/`           charts used in the report and slides

## Reproduce
    pip install scipy matplotlib
    python run_experiments.py tune
    python run_experiments.py failover
    python run_experiments.py spurious
    python run_experiments.py throughput
    python run_experiments.py stress
    python analyze.py

Everything is seeded, so reruns give identical numbers. Total runtime is a few minutes on one core.

## Adaptive policy
base = clamp(mean + k * stddev, Tmin, Tmax) over the last 100 leader-message inter-arrival times;
timeout = uniform(base, 2 * base). Tuned: k = 8, Tmin = 100 ms, Tmax = 1000 ms.

## Not implemented
Snapshots/log compaction, membership changes, real disk persistence (state survives restart in memory).
