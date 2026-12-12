"""Junta los resultados de results/ en tablas (results/summary/) y gráficas (report/figures/).

Uso: python scripts/aggregate_results.py
Lee results/<run>/ (search_summary, pipeline, freshness, verify, faults, routing, search_timeline)
y results/resources/*.csv (recursos por nodo, uno por ordenador).
"""
import csv
import glob
import json
import os
import statistics as st

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, "results")
SUM = os.path.join(RES, "summary")
FIG = os.path.join(ROOT, "report", "figures")
os.makedirs(SUM, exist_ok=True)
os.makedirs(FIG, exist_ok=True)

# Paleta (categórica, validada para daltonismo): A azul, B naranja; textos en grises.
COL = {"A": "#257de0", "B": "#f47230"}
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
RED = "#ec4647"
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9, "axes.edgecolor": INK2, "axes.labelcolor": INK,
    "xtick.color": INK2, "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "legend.frameon": False, "savefig.dpi": 200, "savefig.bbox": "tight",
})


def rows(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def runs(pattern):
    return sorted(d for d in glob.glob(os.path.join(RES, pattern)) if os.path.isdir(d))


def write(name, header, data):
    with open(os.path.join(SUM, name), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(data)


def mean(xs):
    return st.mean(xs) if xs else float("nan")


# ---------------------------------------------------------------- benchmarks
exp = {}   # (design, n) -> list of dicts por repetición
for d in runs("[AB]-n?-exp-r?"):
    run = os.path.basename(d)
    design, n = run[0], int(run[3])
    pipe = rows(os.path.join(d, "pipeline.csv"))[0]
    search = {int(r["concurrency"]): r for r in rows(os.path.join(d, "search_summary.csv"))}
    fresh = rows(os.path.join(d, "freshness.csv"))
    ver = json.load(open(glob.glob(os.path.join(d, "verify_*.json"))[0], encoding="utf-8"))
    runinfo = rows(os.path.join(d, "run.csv"))[0]
    probes = {}
    for r in fresh:
        p = probes.setdefault(r["probe"], [])
        p.append((int(r["upload_to_visible_ms"]), int(r["freshness_ms"])))
    exp.setdefault((design, n), []).append({
        "run": run, "pipe": pipe, "search": search, "verify": ver, "duration": int(runinfo["duration_s"]),
        "visible_all_ms": [max(u for u, _ in v) for v in probes.values()],
        "spread_ms": [max(f for _, f in v) for v in probes.values()],
    })

table = []
for (design, n), reps in sorted(exp.items()):
    for r in reps:
        s32 = r["search"][32]
        table.append([r["run"], design, n, r["duration"], r["pipe"]["ingested"], r["pipe"]["ingest_s"],
                      r["pipe"]["searchable_s"], r["pipe"]["bytes_downloaded"],
                      *(r["search"][c]["throughput_qps"] for c in (1, 4, 16, 32)),
                      s32["mean_ms"], s32["p95_ms"], s32["p99_ms"], s32["max_ms"],
                      sum(int(r["search"][c]["errors"]) for c in r["search"]),
                      round(mean(r["visible_all_ms"])), max(r["spread_ms"]),
                      r["verify"]["problems"], r["verify"]["ok"]])
write("benchmarks_per_run.csv",
      ["run", "design", "workers", "window_s", "ingested", "ingest_s", "searchable_s", "bytes_downloaded",
       "qps_c1", "qps_c4", "qps_c16", "qps_c32", "mean_ms_c32", "p95_ms_c32", "p99_ms_c32", "max_ms_c32",
       "errors", "upload_to_visible_all_ms", "max_spread_between_nodes_ms", "verify_problems", "verify_ok"],
      table)

agg = []
for (design, n), reps in sorted(exp.items()):
    q = [float(r["search"][32]["throughput_qps"]) for r in reps]
    p95 = [float(r["search"][32]["p95_ms"]) for r in reps]
    mn = [float(r["search"][32]["mean_ms"]) for r in reps]
    ing = [float(r["pipe"]["ingest_s"]) for r in reps]
    srch = [float(r["pipe"]["searchable_s"]) for r in reps]
    vis = [v for r in reps for v in r["visible_all_ms"]]
    agg.append([design, n, len(reps), round(mean(q)), round(st.median(q)), round(min(q)), round(max(q)),
                round(st.pstdev(q)),
                round(mean(mn), 1), round(mean(p95), 1), round(mean(ing), 1), round(mean(srch), 1),
                round(98 / mean(ing), 2), round(mean(vis)), sum(r["verify"]["problems"] for r in reps)])
write("benchmarks_by_config.csv",
      ["design", "workers", "reps", "qps_c32_mean", "qps_c32_median", "qps_c32_min", "qps_c32_max", "qps_c32_sd",
       "mean_ms_c32", "p95_ms_c32", "ingest_s", "searchable_s", "books_per_s", "upload_to_visible_ms",
       "verify_problems"], agg)

conc = []
for (design, n), reps in sorted(exp.items()):
    for c in (1, 4, 16, 32):
        conc.append([design, n, c, round(mean([float(r["search"][c]["throughput_qps"]) for r in reps])),
                     round(mean([float(r["search"][c]["mean_ms"]) for r in reps]), 1),
                     round(mean([float(r["search"][c]["p95_ms"]) for r in reps]), 1)])
write("benchmarks_by_concurrency.csv", ["design", "workers", "concurrency", "qps", "mean_ms", "p95_ms"], conc)

# ---------------------------------------------------------------- caídas
chaos = []
timelines = {}
for d in runs("[AB]-n4-crash?-r?"):
    run = os.path.basename(d)
    # el texto del suceso puede llevar comas sin comillas (p. ej. "crash ip1,ip2"): se junta de nuevo
    with open(os.path.join(d, "faults.csv"), newline="", encoding="utf-8") as f:
        faults = [{"epoch_ms": r[0], "event": ",".join(r[2:])} for r in list(csv.reader(f))[1:]]
    t_crash = next(int(f["epoch_ms"]) for f in faults if f["event"].startswith("fault"))
    crashed = next(f["event"] for f in faults if f["event"].startswith("fault")).split("crash ")[1].split(",")
    ev = json.load(open(os.path.join(d, "routing.json"), encoding="utf-8"))
    s = rows(os.path.join(d, "search_summary.csv"))[0]
    ver = json.load(open(glob.glob(os.path.join(d, "verify_*.json"))[0], encoding="utf-8"))

    def first(kind, host):
        return next(((e["ts"] - t_crash) / 1000 for e in ev
                     if e["event"] == kind and e["host"] == host and e["ts"] >= t_crash), None)

    removed = [first("REMOVED_AFTER_ERROR", h) for h in crashed]
    left = [first("LEFT", h) for h in crashed]
    ready = [first("READY", h) for h in crashed]
    others = sorted({f'{e["event"]}:{e["host"]}' for e in ev if e["host"] not in crashed})
    chaos.append([run, run[0], run.split("-")[2], "+".join(crashed), s["throughput_qps"], s["requests"],
                  s["errors"], s["retried"], s["p95_ms"], s["max_ms"],
                  max(x for x in removed if x is not None) if any(removed) else "",
                  max(x for x in left if x is not None) if any(left) else "",
                  max(x for x in ready if x is not None) if any(ready) else "",
                  ";".join(others), ver["problems"], len(ver["documents_missing"]), ver["ok"]])
    tl = rows(os.path.join(d, "search_timeline.csv"))
    t_restore = next(int(f["epoch_ms"]) for f in faults if f["event"].startswith("restore"))
    t_start = next(int(f["epoch_ms"]) for f in faults if f["event"].startswith("start"))
    during = rows(glob.glob(os.path.join(d, "tasks_*-during.csv"))[0])
    index_end = max(int(r["done_at"]) for r in during if r["type"] == "INDEX" and r["done_at"])
    timelines[run] = {"t": [int(r["epoch_s"]) - t_crash / 1000 for r in tl],
                      "ok": [int(r["ok"]) for r in tl], "err": [int(r["errors"]) for r in tl],
                      "removed": removed, "left": left, "ready": ready,
                      "restart": (t_restore - t_crash) / 1000, "busy": ((t_start - t_crash) / 1000,
                                                                         (index_end - t_crash) / 1000)}
write("chaos_per_run.csv",
      ["run", "design", "test", "crashed", "qps", "requests", "errors", "retried", "p95_ms", "max_ms",
       "removed_from_pool_s", "left_registry_s", "ready_again_s", "other_pool_events", "verify_problems",
       "documents_missing", "verify_ok"], chaos)

# ---------------------------------------------------------------- recursos
res = {}
for f in glob.glob(os.path.join(RES, "resources", "*.csv")):
    node = os.path.basename(f).split("_")[0]
    for r in rows(f):
        res[(node, r["run_id"])] = r
nodes = ["C", "N1", "N2", "N3", "N4"]
rtab = []
for (design, n), reps in sorted(exp.items()):
    for node in nodes:
        vals = [res.get((node, r["run"])) for r in reps]
        vals = [v for v in vals if v and v["samples"] not in ("", "0") and float(v["worker_rss_max_mb"] or 0) > 0]
        if not vals:
            continue
        g = lambda k: round(mean([float(v[k]) for v in vals]), 1)
        rtab.append([design, n, node, len(vals), g("worker_cpu_mean"), g("worker_cpu_max"),
                     g("worker_rss_max_mb"), g("host_cpu_mean"), g("net_sent_kb_s"), g("net_recv_kb_s"),
                     g("gateway_cpu_mean")])
write("resources_by_config.csv",
      ["design", "workers", "node", "reps", "worker_cpu_mean_pct", "worker_cpu_max_pct", "worker_rss_max_mb",
       "host_cpu_mean_pct", "net_sent_kb_s", "net_recv_kb_s", "gateway_cpu_mean_pct"], rtab)

# ---------------------------------------------------------------- gráficas
NS = [2, 3, 4, 5]


def end_label(ax, x, y, text, color):
    ax.annotate(text, (x, y), xytext=(6, 0), textcoords="offset points", va="center",
                color=INK, fontsize=8.5, fontweight="bold")
    ax.plot([], [], color=color)


# 1. throughput a c=32 frente a número de workers (mediana de 3 repeticiones, barras = mínimo y máximo)
fig, ax = plt.subplots(figsize=(6.2, 3.1))
for design in "AB":
    m = [st.median([float(r["search"][32]["throughput_qps"]) for r in exp[(design, n)]]) for n in NS]
    lo = [m[i] - min(float(r["search"][32]["throughput_qps"]) for r in exp[(design, n)]) for i, n in enumerate(NS)]
    hi = [max(float(r["search"][32]["throughput_qps"]) for r in exp[(design, n)]) - m[i] for i, n in enumerate(NS)]
    ax.errorbar(NS, m, yerr=[lo, hi], color=COL[design], lw=2, marker="o", ms=6, capsize=3, elinewidth=1,
                mec="white", mew=1.5, label=f"Design {design}")
    end_label(ax, NS[-1], m[-1], f"Design {design}", COL[design])
ax.set_xticks(NS, ["n2\nN1+N2", "n3\nC+N1+N2", "n4\nN1–N4", "n5\nC+N1–N4"])
ax.set_xlim(1.7, 5.7)
ax.set_ylim(0, None)
ax.set_ylabel("queries/s (32 clients)")
ax.legend(loc="upper left", ncol=2)
fig.savefig(os.path.join(FIG, "scaling_throughput.png"))
plt.close(fig)

# 2. tiempo de ingesta+indexación
fig, ax = plt.subplots(figsize=(6.2, 2.8))
for design in "AB":
    m = [mean([float(r["pipe"]["searchable_s"]) for r in exp[(design, n)]]) for n in NS]
    ax.plot(NS, m, color=COL[design], lw=2, marker="o", ms=6, mec="white", mew=1.5, label=f"Design {design}")
    end_label(ax, NS[-1], m[-1], f"Design {design}", COL[design])
ax.set_xticks(NS, ["n2", "n3", "n4", "n5"])
ax.set_xlim(1.7, 5.7)
ax.set_ylim(0, None)
ax.set_ylabel("seconds until 98 books searchable")
ax.set_xlabel("configuration (number of workers)")
ax.legend(loc="upper right", ncol=2)
fig.savefig(os.path.join(FIG, "scaling_ingest.png"))
plt.close(fig)

# 3. throughput frente a concurrencia (dos paneles)
fig, axes = plt.subplots(1, 2, figsize=(6.6, 2.8), sharey=False)
shades = {"A": ["#a9cdf5", "#6aa6ea", "#257de0", "#174e8c"], "B": ["#f9c3a6", "#f69a6b", "#f47230", "#9c4318"]}
for ax, design in zip(axes, "AB"):
    ends = {}
    for i, n in enumerate(NS):
        q = [mean([float(r["search"][c]["throughput_qps"]) for r in exp[(design, n)]]) for c in (1, 4, 16, 32)]
        ax.plot([1, 4, 16, 32], q, color=shades[design][i], lw=2, marker="o", ms=4.5, mec="white", mew=1)
        ends[n] = q[-1]
    gap = max(ends.values()) * 0.06          # separa las etiquetas que caen juntas
    placed = []
    for n, y in sorted(ends.items(), key=lambda kv: kv[1]):
        y = max([y] + [p + gap for p in placed])
        placed.append(y)
        ax.annotate(f"n{n}", (32, ends[n]), xytext=(38, y), textcoords="data", va="center", fontsize=8, color=INK)
    ax.set_xscale("log", base=2)
    ax.set_xticks([1, 4, 16, 32], ["1", "4", "16", "32"])
    ax.set_xlim(0.8, 56)
    ax.set_ylim(0, None)
    ax.set_title(f"Design {design}", color=INK, fontsize=9.5, fontweight="bold", loc="left")
    ax.set_xlabel("concurrent clients")
axes[0].set_ylabel("queries/s")
fig.tight_layout()
fig.savefig(os.path.join(FIG, "concurrency.png"))
plt.close(fig)

# 4. caídas: consultas por segundo alrededor de la caída
panels = [("A-n4-crash1-r1", "Design A, N4 crashed"), ("A-n4-crash2-r1", "Design A, N3 + N4 crashed"),
          ("B-n4-crash1-r1", "Design B, N4 crashed")]
fig, axes = plt.subplots(3, 1, figsize=(6.6, 5.6), sharex=True)
for ax, (run, title) in zip(axes, panels):
    t = timelines[run]
    color = COL[run[0]]
    ax.plot(t["t"], t["ok"], color=color, lw=1.6)
    errs = [(x, e) for x, e in zip(t["t"], t["err"]) if e]
    if errs:
        ax.scatter([x for x, _ in errs], [0] * len(errs), color=RED, s=22, zorder=3, edgecolor="white", lw=1)
        ax.annotate(f"{sum(e for _, e in errs)} failed requests", (errs[0][0], 0), xytext=(-8, 6),
                    textcoords="offset points", fontsize=7.5, color=INK, ha="right",
                    bbox=dict(fc="white", ec="none", pad=0.4))
    top = max(t["ok"]) * 1.32
    ax.axvspan(*t["busy"], color="#f0f0f0", lw=0)
    ax.annotate("ingest + index\nbooks 61–100", (t["busy"][0], top), xytext=(3, -3), textcoords="offset points",
                fontsize=7, color=INK2, va="top")
    marks = [("crash", 0), ("out of pool", max(x for x in t["removed"] if x is not None)),
             ("left registry", max(x for x in t["left"] if x is not None)),
             ("worker restarted", t["restart"]),
             ("READY", max(x for x in t["ready"] if x is not None))]
    for i, (label, x) in enumerate(marks):
        ax.axvline(x, color=INK2, lw=0.8, ls=(0, (3, 2)))
        ax.annotate(f"{label} {x:+.1f} s" if x else label, (x, top), xytext=(3, -3 - 9 * (i % 3)),
                    textcoords="offset points", fontsize=7, color=INK, va="top",
                    bbox=dict(fc="white", ec="none", pad=0.4))
    ax.set_ylim(0, top)
    ax.set_title(title, color=INK, fontsize=9, fontweight="bold", loc="left")
    ax.set_ylabel("successful q/s")
axes[-1].set_xlabel("seconds since the crash (8 closed-loop clients through the gateway)")
fig.tight_layout()
fig.savefig(os.path.join(FIG, "chaos_timeline.png"))
plt.close(fig)

# 5. CPU del worker por nodo, n4 (mismos 4 portátiles en A y B)
fig, ax = plt.subplots(figsize=(6.2, 2.6))
lap = ["N1", "N2", "N3", "N4"]
w = 0.36
for j, design in enumerate("AB"):
    vals = []
    for node in lap:
        v = [r for r in rtab if r[0] == design and r[1] == 4 and r[2] == node]
        vals.append(v[0][4] if v else 0)
    xs = [i + (j - 0.5) * (w + 0.03) for i in range(len(lap))]
    ax.bar(xs, vals, width=w, color=COL[design], label=f"Design {design}", edgecolor="white", linewidth=1)
    for x, v in zip(xs, vals):
        ax.annotate(f"{v:.0f}", (x, v), xytext=(0, 2), textcoords="offset points", ha="center", fontsize=7.5,
                    color=INK)
ax.set_xticks(range(len(lap)), ["N1 Galaxy Book3", "N2 MacBook Air", "N3 ASUS TUF", "N4 MacBook Pro"])
ax.set_ylabel("worker CPU, mean %\n(100 = one core)")
ax.set_ylim(0, 26)
ax.legend(loc="upper left", ncol=2)
fig.savefig(os.path.join(FIG, "resources_cpu_n4.png"))
plt.close(fig)

print("tablas en", SUM)
print("gráficas en", FIG)
for r in agg:
    print(r)
for r in chaos:
    print(r[:13])
