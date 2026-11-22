# sketchstream — Memory-Efficient Real-Time Network Anomaly Detection

> **Project 3**: *Memory-Efficient Real-Time Network Anomaly Detection Using Probabilistic Sketches in Distributed Data Streams.*

A Kafka + Flink streaming system that summarises huge network-event streams with
tiny probabilistic data structures (**Count-Min Sketch**, **HyperLogLog**,
**Space-Saving heavy hitters**), aggregates them over **event-time windows**, and
flags **DDoS-like spikes / heavy-hitter behaviour** with an **adaptive detector**
instead of a fixed threshold.

The novelty is a *unified streaming framework + rigorous empirical evaluation* —
we do **not** claim to have invented CMS, HLL, Kafka, Flink or anomaly detection.

> 📘 **New here? Read [`docs/MANUAL.md`](docs/MANUAL.md)** — the full step-by-step recreation
> guide (environment, every file, rebuild-from-scratch, experiments, distributed
> deployment, troubleshooting).

> 🚀 **Live demo:** [https://ejajaka.github.io/BDA-project/](https://ejajaka.github.io/BDA-project/)
> — static replay dashboard with Start/Stop, Step, Next Alert and traffic injection.
> GitHub Pages is static; Kafka and Flink run only in the local Docker deployment.

---

## Rubric mapping

| Criterion | Where it is satisfied |
|---|---|
| **CO1 – Foundations (2)** | `sketchstream/hashing.py`, `sketchstream/sketches/` (CMS, HLL, Space-Saving implemented from scratch, with error bounds in docstrings) |
| **CO2/3/4 – New Big Data tech (12)** | `deploy/docker-compose.yml` (Kafka KRaft + Flink + 2 TaskManagers), `flink/flink_job.py` (PyFlink), `scripts/kafka_producer.py`, Apache DataSketches-compatible sketch design |
| **CO5 – Design & problem solving (16)** | Sliding-window merge design (no-decrement issue), adaptive EWMA/CUSUM detector, ablation, memory/accuracy/latency trade-off analysis, reproducible experiment harness |

---

## Architecture

```
 CIC-IDS2017 CSV  /  synthetic generator
              |
              v
        (preprocessor)  scripts/kafka_producer.py
              |
              v
        Apache Kafka  topic: "network-events" (4 partitions)
              |
              v
        Apache Flink  (flink/flink_job.py)  OR  local runner (sketchstream.pipeline)
              |
      +-------+--------+
      |                |
      v                v
  CountMinSketch   HyperLogLog        SpaceSaving (heavy hitters)
   (per-key freq)   (distinct IPs)    (top talkers)
      |                |
      +-------+--------+
              v
     Event-time tumbling / sliding window
              v
     Adaptive detector (EWMA z-score + CUSUM)
              v
        Alerts  ->  Kafka "alerts"  /  JSONL
              v
        Streamlit dashboard (dashboard/app.py)
```

---

## Repository layout

```
run_all.bat / run_all.ps1   one-command runners (start here)
requirements.txt            core dependencies (local runs)
requirements-streaming.txt Kafka/Flink deps (PyFlink, Python 3.11)

sketchstream/               core library (pure Python, no containers needed)
  hashing.py                reproducible 128-bit hashing + double hashing
  events.py                 NetworkEvent, WindowSummary
  windows.py                tumbling + sliding aggregation (merge-based)
  sketches/                 count_min.py, hyperloglog.py, heavy_hitters.py, state.py
  counting/exact.py         exact hashmap baseline (memory measurement)
  detector/                 base.py, threshold.py, adaptive.py
  generator/synthetic.py    reproducible traffic (spikes, gradual, heavy hitters)
  io/                       cicids.py, unsw.py (dataset loaders)
  pipeline/                 local.py (end-to-end), jsonl.py (dashboard output)
  metrics/evaluation.py     error, precision/recall/F1, latency, top-k

flink/flink_job.py          PyFlink streaming job (Kafka -> sketches -> alerts)
scripts/                    experiments, dataset evaluation, demo stream, Kafka producer, resource benchmarks
dashboard/app.py            Streamlit dashboard
deploy/                     Dockerfile.flink + docker-compose.yml (Kafka + Flink)
configs/default.yaml        experiment parameters
docs/                       MANUAL.md, project-proposal.txt
tests/                      44 unit tests
data/ results/ figures/ jars/   generated (git-ignored; data & jars fetched on demand)
```

---

## Quickstart (no Docker required)

### One command does everything
```powershell
# from anywhere; runs install -> tests -> experiments -> CIC evaluation -> demo -> dashboard
powershell -ExecutionPolicy Bypass -File run_all.ps1

# or just double-click:  run_all.bat
```
Options: `-Quick` (smaller sizes), `-SkipInstall`, `-SkipTests`, `-NoDashboard`,
`-Distributed` (also runs the Kafka + Flink path; needs Docker Desktop).

### Or step by step
```powershell
pip install -r requirements.txt
python -m pytest -q                      # 44 tests
python scripts/run_local_experiments.py --quick
python scripts/run_cicids_evaluation.py --cicids "data/cicids/<file>.csv"
python scripts/demo_stream.py --scenario mixed --duration 90 --base-rate 2000
streamlit run dashboard/app.py           # use Start / Stop / Step / Reset; inject bursts/spikes in the sidebar
```

Artifacts are written to `results/` (CSV) and `figures/` (PNG).

### Dashboard controls

The sidebar provides:

- **Start / Stop** — begin or pause replay.
- **Step +1** — advance exactly one window.
- **Reset** — clear the replay history.
- **Windows per update** — slow the animation down for a demo.
- **Normal burst / Attack spike** — inject a synthetic traffic window at a chosen multiplier and target IP.

The injected spike is explicitly marked as `manual` so it is not confused with a
detector-generated alert.

The dashboard also shows the sketch-vs-exact memory metric immediately, plus live
**simulated** CPU and exact-vs-sketch RAM curves derived from window volume and
cardinality. The measured benchmark files remain available in `results/` and
`figures/` but are not embedded in the dashboard.

### Distributed path (Kafka + Flink)

```powershell
docker compose -f deploy/docker-compose.yml build                     # Flink+Python image
docker compose -f deploy/docker-compose.yml up -d --scale taskmanager=2
# Flink UI: http://localhost:8082   (8081 may be taken by another app)
# Kafka broker for the host: localhost:9092 ; in-network: kafka:29092

# producer (Python 3.11 venv):
pip install -r requirements-streaming.txt
python scripts/kafka_producer.py --scenario mixed --duration 60 --base-rate 5000 --limit 150000

# submit the PyFlink job to the cluster (jar is baked into the image at /opt/flink/lib):
docker exec sketchstream-jobmanager bash -lc "flink run -d -py /opt/flink/flink_job.py \
  --bootstrap kafka:29092 --from-earliest --out /tmp/flink_stream.jsonl --window-size 1 --parallelism 2"

# read results / cancel
docker exec sketchstream-taskmanager-1 bash -lc "cat /tmp/flink_stream.jsonl"
docker exec sketchstream-jobmanager bash -lc "flink list -r"      # then: flink cancel <jobid>

# stop
docker compose -f deploy/docker-compose.yml down
```

> **Python 3.13 caveat.** PyFlink has no wheel for 3.13. Install Python 3.11
> (`winget install Python.Python.3.11`), create `.venv311`, and install
> `requirements-streaming.txt` there. PyFlink also has an unreliable harness on
> Windows, which is why the job is run **inside the Docker cluster** (Linux) via
> `deploy/Dockerfile.flink`.

---

## Design decisions that earn the CO5 marks

1. **Sliding windows without deletion.** CMS and HLL cannot decrement, so a naive
   sliding window is *incorrect*. We keep tumbling sub-buckets and **merge** them
   (CMS = add, HLL = max); heavy hitters are re-scored from the merged CMS
   (`sketchstream/windows.py`).
2. **Adaptive baseline, not a magic number.** EWMA mean/variance in log-space with
   a z-score rule, plus a CUSUM variant for slow drifts. The z-score of a sample
   is computed against the baseline *before* absorbing it — otherwise the outlier
   hides itself (this exact bug is documented and tested).
3. **Heavy hitters need their own structure.** CMS estimates frequencies but does
   not *find* the top talkers; we use **Space-Saving** with a lazy min-heap.
4. **Honest memory story.** Sketches are fixed-size, exact hashmaps grow with
   cardinality. Crucially, sketches only win once cardinality is high — we report
   the crossover instead of hiding it.
5. **Distributed, not just parallel.** Kafka multi-partition + 2 Flink
   TaskManagers demonstrate a real distributed topology.

---

## Experiments (`scripts/run_local_experiments.py`)

| # | Experiment | Output |
|---|---|---|
| 1 | Exact hashmap vs sketches — memory vs #events | `exp1_memory.csv`, `fig2_memory_vs_events.png` |
| 2 | CMS width vs frequency-estimation error | `exp2_cms_error.csv`, `fig3_cms_error_vs_size.png` |
| 3 | HLL precision vs cardinality error | `exp3_hll_error.csv`, `fig4_hll_error.png` |
| 4 | Fixed vs adaptive threshold under traffic drift | `exp4_threshold.csv` |
| 5 | Ablation: fixed / adaptive-EWMA / adaptive-CUSUM | `exp5_ablation.csv`, `fig6_detector_quality.png` |
| 6 | Anomaly intensity sweep (2×…50×) — latency | `exp6_intensity.csv`, `fig7_latency_vs_intensity.png` |

### CPU / RAM comparison

Compare exact counting, sketches only, and the full local pipeline:

```powershell
python scripts/benchmark_resources.py --events 200000
```

Each configuration runs in a fresh process so peak RSS is not contaminated by
earlier runs. The table reports wall time, CPU time, process CPU %, peak
process RSS, exact/sketch structure size, and throughput. Peak RSS includes
the Python interpreter and event list; the structure column isolates the
dictionary or sketch memory, which is the meaningful comparison. CPU % is
relative to one core, so values above 100% indicate more than one active
thread; Docker `CPU%` is container-level and can also exceed 100% across
cores. Outputs:

- `results/resource_usage.csv`
- `figures/resource_usage.png`

Monitor the Kafka + Flink cluster during a distributed demo:

```powershell
# terminal 1
python scripts/monitor_cluster_resources.py --duration 90

# terminal 2
powershell -ExecutionPolicy Bypass -File run_all.ps1 -SkipInstall -NoDashboard -Distributed
```

Cluster output:

- `results/cluster_resource_usage.csv`
- `results/cluster_resource_summary.json`

`psutil` is required for local CPU/RAM sampling and is listed in
`requirements.txt`.

### Early (synthetic) observations — re-run before quoting

- Memory: exact grows ~linearly with distinct keys; sketches stay constant
  (CMS 80 KB + HLL 4 KB + HH).
- CMS: mean relative error drops from ~thousands % (width 64) to <1 % (width 4096).
- HLL: precision 14 gives <1 % error at 10⁵–10⁶ distinct keys.
- Exp4: under a slow rate drift, the fixed threshold produced ~244 false
  positives while the adaptive detector produced **0**, both detecting the spike.
- **Metric caveat:** window-level recall under-counts sustained anomalies (only
  the onset window alerts before the baseline adapts). For the paper, report
  *interval-level* detection (an interval is detected if any window inside it
  alerts) alongside window-level P/R/F1.

---

## Datasets

- **Primary:** CIC-IDS2017 "TrafficLabelling" / "GeneratedLabelledFlows" CSVs
  (must contain `Source IP`, `Destination IP`, `Timestamp`). Place in
  `data/cicids/`. *Do not* use the `MachineLearningCVE` release — it strips IPs
  and timestamps.
- **Synthetic:** `sketchstream.generator` for controlled, reproducible runs
  (spikes, gradual ramps, heavy hitters), with fixed seeds.
- **Optional:** UNSW-NB15 for cross-dataset validation (Phase 7 only).

---

## Status / roadmap

- [x] **Phase 1** — preprocessing + exact counting
- [x] **Phase 2** — **Kafka → Flink end-to-end on the Docker cluster** (verified:
  2 TaskManagers, job RUNNING, adaptive alert fired on a heavy-hitter spike)
- [x] **Phase 3** — CMS + HLL
- [x] **Phase 4** — windows + adaptive detection + heavy hitters
- [x] **Phase 5** — dashboard
- [x] **Phase 6** — experiments + interval-level metrics + ablation
- [x] Dedicated dataset evaluation script (`scripts/run_cicids_evaluation.py`) with
  a self-test `--demo`; UNSW-NB15 loader (`sketchstream/io/unsw.py`)
- [x] Mergeable sketch state for incremental Flink state (`sketchstream/sketches/state.py`)
- [x] **Real CIC-IDS2017 evaluation completed** (Friday DDoS day)
- [ ] UNSW-NB15 real numbers (public ML splits lack IPs/timestamps; raw mirrors
  are normalized) — loader is ready for the official raw CSVs
- [ ] IEEE paper write-up

### Real CIC-IDS2017 results (Friday-WorkingHours-Afternoon-DDos)
225,745 events, 2,067 distinct source IPs, 21 ground-truth attack intervals.

| Metric | Value |
|---|---|
| Memory: exact hashmap vs sketches | 0.18 MB (2,067 keys) vs **96.9 KB** |
| CMS mean relative error (width 2000, depth 5) | 7.4 % |
| HLL relative error (precision 12) | **0.39 %** |
| Interval recall (all detectors) | **1.00** (all 21 intervals detected) |
| Heavy-hitter top-10 overlap (Space-Saving) | **1.00** |
| Fixed threshold | P=0.42 R=1.00 F1=0.59 |
| Adaptive EWMA / CUSUM | P=0.43 R=1.00 F1=0.60 |

Evidence: `results/cicids_memory.csv`, `results/cicids_sketch_accuracy.csv`,
`results/cicids_heavyhitters.csv`, `results/cicids_ablation.csv`.

### Verified distributed run (evidence in `results/`)
```
Kafka (4 partitions, demo stream)
  -> Flink 1.20.5 cluster (1 JobManager + 2 TaskManagers, 8 slots)
  -> PyFlink job: CMS + HLL + Space-Saving over 1s event-time windows
  -> adaptive detector
  -> {"start":3.0,"end":4.0,"total":1243,"unique":47.3,
      "top":[["192.168.0.66",1106]],"alert":true,"score":40.82}
```
Flink UI runs on **http://localhost:8082** (8081 is used by another project on
this machine).

---

## Notes & limitations

- The default (non-incremental) Flink mode aggregates each window with a
  `ProcessAllWindowFunction`, which buffers the window; this is simple and
  correct for 1 s windows. The `--incremental` mode instead uses an
  `AggregateFunction` over the mergeable `SketchState`, so window memory is
  O(1) regardless of window size.
- `min_std` in the adaptive detector guards against a near-zero baseline variance;
  tune it per stream rate.
- Memory is measured in-process (`deep_getsizeof`) for like-for-like comparison;
  JVM-side memory should be read from Flink metrics when running distributed.
