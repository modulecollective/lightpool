# Stalled-I/O fixture baseline

Declared before the first cell was recorded. Nothing below may change once
`evidence.tsv` exists.

## Question

The pause fixtures (`threshold`, `interval`) do not make a slow node accuse
healthy members: a stopped process has no probe in flight, and on resume it
handles its backlog before the timers it beat. Lifeguard's local health was
built for the other case, a node whose own slowness makes it time out probes
of healthy peers. The `stall-*` cases model that as delayed I/O with punctual
timers: every datagram, stream open and stream chunk sent to or from four
nodes is delayed by D inside the fault windows, and their timers keep firing
on time. This record asks two things of the current baseline:

1. Is it a positive workload: do impaired observers accuse healthy members?
2. If so, does local health matter here: does turning it off
   (`AwarenessMax` 1) raise healthy-subject suspect time, and how do the
   ordinary timeout retunes compare?

There is no candidate. `am1` is a component ablation of the baseline; the
other three overlays are the retuned baselines a later candidate has to beat.

## Arms

| Arm | Protocol |
| --- | --- |
| `base` | defaults |
| `am1` | `overlays/am1.json`: `AwarenessMax` 1 (local health off) |
| `pt900` | `overlays/pt900.json`: `ProbeTimeout` 900 ms |
| `pi2s` | `overlays/pi2s.json`: `ProbeInterval` 2 s |
| `sm5` | `overlays/sm5.json`: `SuspicionMult` 5 |

Every arm runs the pinned `base` source through `-protocol`; nothing is
patched. The verdict deadline is `ProbeInterval × (health + 1)`, so `pt900`
only delays escalation to helpers; `pi2s` is the retune expected to absorb
the 600 ms anomaly at the price of crash latency.

## Cells

`run.sh` holds the grid in launch order; 300 cells, replicates 1–10
(development indices, as in every fixture's first record).

| Block | Cases | Arms | Cells |
| --- | --- | --- | ---: |
| deciding | `stall-600ms`, `stall-2400ms`, `stall-interval-600ms`, `stall-interval-2400ms`, `stall-healthy` | base, am1 | 100 |
| retunes | the same five | pt900, pi2s, sm5 | 150 |
| crash latency | `crash` | all five | 50 |

Stop launching once packed evidence passes 4 GiB or campaign time passes 6
hours, and list the unlaunched cells in `unlaunched.tsv`. No retries, no
added replicates, no outcome-driven extension. A grid that stops inside the
deciding block is an incomplete record, not a result. A cell that is not
`complete` (failure, invalid warm-up) counts against every rule it would
have to satisfy.

## Measures (`cells.tsv`)

From `summary.json`, so `-reduce` reproduces them:

- `impairedHealthyEpisodes`, `healthyHealthyEpisodes`: suspicion episodes,
  meaning `nonAlive` episodes whose first segment is `suspect`, carry-ins
  excluded. Impaired observer about a healthy subject is label
  `FP-analogue` without `FP-minus-analogue`; healthy about healthy is
  `FP-minus-analogue`. `impairedSubjectEpisodes` counts episodes about an
  anomaly node, which are reported and never counted as false.
- `fpDead`, `fpMinusDead`: `FP-analogue` and `FP-minus-analogue` dead
  declarations.
- `fpSuspectNS`, `fpDeadNS` (`FP-analogue` population: any observer,
  healthy subject) and `fpMinusSuspectNS`, `fpMinusDeadNS` (healthy
  observers only): pair-nanoseconds from the `nonAlive` family.
- Crash latency columns for `crash`, and measured-interval traffic.

From the trace, by `tracestats` in this record: probe timeouts and the
highest health score in the measured interval by observer class, suspicion
starts about healthy subjects by observer class (the cross-check for the
episode counts), and `chunkOrder`, which is `ordered` when no stream write
ever had two chunks in flight.

## Decision rules

Fixed before any cell runs; `analyze.py` applies them to `cells.tsv`.

1. **Positive workload.** A stall case is positive if, under `base`,
   `impairedHealthyEpisodes` ≥ 20 in at least 8 of its 10 replicates, and
   `stall-healthy` under `base` has `impairedHealthyEpisodes` = 0 in every
   replicate. If no case is positive, the fixture is null: say which step
   failed (impaired probes did not time out, accusations did not spread, or
   they were refuted before any observer counted them) and stop.
2. **Local health matters.** In a positive case, `am1`'s `fpSuspectNS`
   summed over the ten replicates is at least 1.3 × `base`'s, and `am1`
   exceeds `base` in at least 8 of the 10 paired replicates. If it does
   not, record plainly that on this anomaly the health counter buys
   nothing measurable.

The retune arms and crash latency are reported, not judged: no candidate
exists to beat them yet.

## Reproduce

```sh
experiments/2026-12-14-stalled-io/run.sh NEW_DIR base-stall-600ms-r1 am1-stall-600ms-r1
python3 experiments/2026-12-14-stalled-io/analyze.py experiments/2026-12-14-stalled-io/cells.tsv results.md results.tex
experiments/2026-12-14-stalled-io/render.sh TOOL_CACHE
```

`run.sh` without `--retain` regenerates the named cells and refuses any
whose row differs from `cells.tsv`. Original attempts are release assets
pinned in `evidence-assets.tsv`; `experiments/evidence-store.sh fetch
2026-12-14-stalled-io` restores them.
