# Search Engine – Stage 3: Distributed Search Cluster

Group **UAV-2** (ULPGC, Big Data 2026/2027): Hugo Amador Hidalgo, Jesús Varela Vasquez, Amai Suárez Navarro.

- Repository: https://github.com/UAV-2/Stage_3
- Video: **[Stage 3] Search Engine Project – UAV-2 (ULPGC)**, https://youtu.be/m-rAsFiBJo8
- Report: [report/report.pdf](report/report.pdf)

The Project Gutenberg search engine of Stages 1 and 2, now distributed over several physical computers. Two designs
are deployed separately with the same code and compared:

| | Design A: complete local copies | Design B: distributed in-memory index |
|---|---|---|
| Where the index lives | Every search node keeps a full copy on its disk and in memory | Partitioned by term across the memory of all nodes (Hazelcast), with backups |
| How an update arrives | The indexer publishes a segment; every search node downloads it | The indexer writes the postings into the cluster and publishes the version |
| Where a query is computed | Locally, without network | On the receiving node, reading the postings over the network |

In both designs:
- **Any worker can ingest, index and search.** It is the same program (`worker.jar`), and its roles can be changed at
  run time without touching the code.
- Coordination goes through **shared state in Hazelcast**: a task queue with expiring leases (if a node dies, another
  takes over its work), a distributed datalake with backups, and a manifest that decides which index version is
  searchable.
- A **gateway** discovers the search instances by itself, checks every second which ones are ready, and spreads the
  queries among them (round robin, one retry on another instance).

Details: [docs/architecture.md](docs/architecture.md) (architecture) and [docs/experiments.md](docs/experiments.md)
(experiment protocol). Both are in Spanish; the report is the English reference.

## Results in one paragraph

Five physical machines (a Windows desktop and four laptops with Fedora, macOS and Windows, all on Wi-Fi). We ran a
baseline plus 3 scaling configurations (2 to 5 workers), in both designs, with 3 repetitions each, and 9 chaos runs.
Every run passed the integrity check. **Design A was 5–8× faster** (2.2–3.1k vs 0.26–0.51k queries/s at 32 clients;
2–6 ms vs 14–31 ms single-client latency). Design B got slower as nodes were added, because more postings reads became
remote. Ingestion speed and freshness (about 2.5 s from upload to visible on every node) were the same in both.
With one node crashed under load, neither design had a failed request. With two nodes crashed (Design A), 0–3 requests
out of about 70,000 failed, and no data was lost. **Recommendation: Design A.** Tables:
[results/summary/](results/summary/); figures: [report/figures/](report/figures/).

## Requirements and versions

| What | Version | Used for |
|---|---|---|
| Java | 17 or later (tested with 21.0.6–21.0.13 and 25.0.5) | Workers, gateway and tools |
| Maven | 3.9 | Build (`mvn clean package`) |
| Hazelcast | 5.5.0 (embedded, fetched by Maven) | Shared state, partitions, backups |
| Javalin / Gson | see `pom.xml` | HTTP and JSON |
| Python 3 + `psutil` (+ `matplotlib` for the figures) | 3.9+ | `scripts/monitor.py`, `scripts/fetch_books.py`, `scripts/aggregate_results.py` |
| bash and curl | | Deployment and experiment scripts (Linux, macOS, or Git Bash on Windows) |

The machines must reach each other over TCP on ports **5701-5710** (Hazelcast), **8081-8090** (internal worker API)
and **8080** (gateway).

## Build

```bash
mvn clean package            # builds, runs the 19 unit tests, produces the jars
mvn clean package -DskipTests
```

This produces `worker/target/worker.jar`, `gateway/target/gateway.jar` and `tools/target/tools.jar`.

## Try it on one computer

This is for rehearsing only: the processes all run on the same computer, so it does **not** show a multi-machine
deployment.

```bash
python3 scripts/fetch_books.py --from-id 1 --count 100     # reference corpus in cache/
bash scripts/local_cluster.sh start a 3 cache                  # 3 workers + gateway, design A
curl -X POST "http://127.0.0.1:8081/admin/ingest?from=1&count=30"
curl "http://127.0.0.1:8080/api/search?q=whale"
bash scripts/local_cluster.sh stop
```

## Deploy on several computers

One worker per computer (at least 2) and the gateway on the control computer. Linux, macOS and Windows (Git Bash) can
be mixed on the same LAN. Every computer has the same project folder with the built jars and the books in `cache/`.

1. **Configuration** (the same file on every computer): `cp deploy/cluster.env.example deploy/cluster.env` and put the
   real IPs in `HZ_MEMBERS`, `GATEWAY_URL` and `WORKER_URL`. The file used in our experiments is
   [deploy/cluster-experiments.env](deploy/cluster-experiments.env).
2. **Check each computer**: `bash scripts/node.sh check` prints its IP, the Java version and how many books it sees, and
   checks that it reaches the other computers' ports. "SIN RESPUESTA" (no answer) means the firewall is blocking them.
3. **Workers**, on every computer of the cluster:
   ```bash
   bash scripts/node.sh start-worker a            # design A (or b), with the three roles
   ```
4. **Gateway**, on the control computer:
   ```bash
   bash scripts/node.sh start-gateway a
   ```
5. **Check the cluster**:
   ```bash
   curl $WORKER_URL/admin/cluster      # members, partitions owned by each, backups
   curl $GATEWAY_URL/gateway/pool      # discovered instances and which ones are ready
   bash scripts/watch_pool.sh          # live view of the routing pool
   bash scripts/dashboard.sh           # live table of every node (used in the video)
   ```
6. **Stop**: `bash scripts/node.sh stop` on every computer. To switch design, stop everything and start again with `b`.
   The two designs use different Hazelcast clusters (`stage3-a`, `stage3-b`).

Windows firewall (administrator PowerShell):
`New-NetFirewallRule -DisplayName "Stage3" -Direction Inbound -Protocol TCP -LocalPort 5701-5710,8080-8090 -Action Allow -Profile Any`

Per-design configuration: [deploy/design-a.env](deploy/design-a.env), [deploy/design-b.env](deploy/design-b.env).
The Hazelcast configuration (TCP/IP join, partitions, backups, failure detection in 10 s) is in
[ClusterNode.java](worker/src/main/java/es/ulpgc/bigdata/searchengine/worker/cluster/ClusterNode.java).

### Change the roles of a worker

```bash
curl -X POST "$WORKER_URL/admin/roles?worker=<worker_id>&roles=index"          # index only
curl -X POST "$WORKER_URL/admin/roles?worker=<worker_id>&roles=ingest,index,search"
curl "$WORKER_URL/admin/matrix"     # node x task matrix with an example id of each task
```

## Experiments

On every computer, for the whole session: `python3 scripts/monitor.py --run-id session --out logs`. From the control
computer:

```bash
bash scripts/experiment.sh a A-n3-exp-r1 1-100 1,4,16,32                 # ingestion, verify, load, freshness
CRASH_NODES=192.168.137.47 bash scripts/chaos.sh a A-n4-crash1-r1 120    # one node crashed under load
python scripts/aggregate_results.py                                       # tables and figures
```

`CRASH_NODES` kills the worker of those computers at second 30 (`POST /admin/crash`, which halts the process without
a goodbye, like `kill -9`); at second 75 the worker is restarted (`RESTORE_CMD` or by hand).

### Where the results are

| Path | Content |
|---|---|
| `results/<run-id>/` | One folder per run (`A-n4-crash1-r2` = design A, 4 workers, one-node crash, repetition 2), see below |
| `results/<run-id>.console.log` | Console output of the run |
| `results/summary/` | Aggregated tables: per run, per configuration, per concurrency level, chaos runs, resources |
| `results/resources/` | CPU, memory and network per machine and run, hardware of each machine, run time windows |
| `results/raw_logs_control_pc/` | Raw logs of the control computer: gateway and worker logs, routing log, node events, 1 s resource samples |
| `report/` | Report (HTML source, PDF, figures) |

Inside each run folder:

| File | Content |
|---|---|
| `pipeline.csv`, `tasks_<run>.csv` | Ingestion and indexing: books/s, postings/s and every task with the worker and host that did it |
| `verify_<run>.json` | Answers vs expected, SHA-256 of the books, published index, retried or taken-over tasks |
| `search_summary.csv`, `search_timeline.csv`, `search_requests.csv` | q/s, mean, p95, max and errors per concurrency level; second by second; every request with its instance |
| `freshness.csv` | Time from upload until each instance returns the new book |
| `cluster_before.json`, `cluster_after.json` | Hosts, workers, roles, threads, partitions and data of each node |
| `routing.json`, `faults.csv` | Changes of the gateway's routing pool, and time of every injected fault |
| `run.csv` | Design, books, concurrency levels, start and end of the run |

`A-n4-exp-r1-antiguo` is a failed first attempt of A-n4-exp-r1 (an HTTP timeout while creating tasks over Wi-Fi), kept
for transparency; it is not used in the results.

### Which runs are behind each table and figure of the report

`python scripts/aggregate_results.py` rebuilds every table in `results/summary/` and every figure in `report/figures/`
from the run folders. Numbers refer to [report/report.pdf](report/report.pdf).

| Report item | Runs | Files |
|---|---|---|
| Section 5.1, integrity | all 24 `*-exp-*` and 9 `*-crash*` runs | `verify_<run>.json`; expected answers in `results/expected_*.json` |
| Table 6, Figure 3 (`scaling_throughput.png`), Figure 4 (`concurrency.png`) | `A-n{2,3,4,5}-exp-r{1,2,3}`, `B-n{2,3,4,5}-exp-r{1,2,3}` | `search_summary.csv` → `summary/benchmarks_by_config.csv`, `benchmarks_by_concurrency.csv`, `benchmarks_per_run.csv` |
| Table 7, Figure 5 (`scaling_ingest.png`), ingestion and freshness | same 24 runs | `pipeline.csv`, `freshness.csv`, `tasks_<run>.csv` → `summary/benchmarks_per_run.csv` |
| Table 8, Figure 6 (`resources_cpu_n4.png`), resources | `A-n4-exp-r{1,2,3}`, `B-n4-exp-r{1,2,3}` | `results/resources/<node>.csv`, `run_windows.csv` → `summary/resources_by_config.csv` |
| Table 9, node × task matrix | `A-n5-exp-r1`, `B-n5-exp-r1` | `pipeline.csv`, `search_summary.csv`, `tasks_<run>.csv` |
| Table 10, Figure 7 (`chaos_timeline.png`, r1 runs), chaos | `A-n4-crash1-r{1,2,3}`, `A-n4-crash2-r{1,2,3}`, `B-n4-crash1-r{1,2,3}` | `faults.csv`, `routing.json`, `search_summary.csv`, `search_timeline.csv`, `search_requests.csv` → `summary/chaos_per_run.csv` |
| Table 11, video timestamps | `A-n4-crash1-r1` (video 1:41–3:20), `B-n4-crash1-r1` (3:31–5:05), `A-n4-crash2-r1` (phone footage, 0:50–1:30) | `results/<run>.console.log` |

## API

| Who uses it | Routes |
|---|---|
| Front-end (through the gateway, port 8080) | `GET /api/search?q&author&language&year&offset&limit`, `GET /api/books/{id}`, `GET /api/search/filters` |
| Gateway → worker (internal) | `GET /search`, `GET /books/{id}`, `GET /search/filters` |
| Health | `GET /health` (alive), `GET /ready` (can answer with the published version), `GET /status` |
| Operations (workers) | `POST /admin/ingest`, `POST /admin/roles`, `POST /admin/reset`, `POST /admin/crash`, `GET /admin/tasks`, `/admin/matrix`, `/admin/cluster`, `/admin/placement`, `/admin/index` |
| Operations (gateway) | `GET /gateway/pool`, `GET /gateway/routing?since=` |

The public API is the Stage 2 one: same parameters, errors and result order. Health and operation routes are not
exposed through the gateway.
