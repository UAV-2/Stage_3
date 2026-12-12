"""Resume, para cada prueba, el uso de recursos de este nodo a partir de logs/resources_*.csv.

Uso: python3 scripts/resource_summary.py results/run_windows.csv [carpeta-de-logs]
La primera entrada es un CSV run_id,start_ms,end_ms (lo genera el ordenador de control).
Imprime un CSV con, por prueba: muestras, CPU del ordenador (media y máximo), CPU del worker
(100 = un núcleo), su memoria máxima, CPU media del gateway (solo en el ordenador de control) y red media.
"""
import collections
import csv
import glob
import os
import sys

windows = [(r["run_id"], int(r["start_ms"]) / 1000, int(r["end_ms"]) / 1000)
           for r in csv.DictReader(open(sys.argv[1]))]
logs = sys.argv[2] if len(sys.argv) > 2 else "logs"
host = collections.defaultdict(dict)                 # epoch -> fila HOST
proc = collections.defaultdict(lambda: [0.0, 0.0, 0.0])   # epoch -> [cpu worker, rss worker, cpu gateway]
for f in glob.glob(os.path.join(logs, "resources_*.csv")):
    for r in csv.DictReader(open(f)):
        t = int(float(r["epoch_s"]))
        if r["process"] == "HOST":
            host[t] = r
        elif r["process"] == "worker":
            proc[t][0] += float(r["cpu_percent"] or 0)
            proc[t][1] += float(r["rss_mb"] or 0)
        elif r["process"] == "gateway":
            proc[t][2] += float(r["cpu_percent"] or 0)

name = os.uname().nodename if hasattr(os, "uname") else os.environ.get("COMPUTERNAME", "?")
print("node,run_id,samples,host_cpu_mean,host_cpu_max,worker_cpu_mean,worker_cpu_max,worker_rss_max_mb,gateway_cpu_mean,net_sent_kb_s,net_recv_kb_s")
for run, t0, t1 in windows:
    ts = [t for t in host if t0 <= t <= t1]
    if not ts:
        print(f"{name},{run},0,,,,,,,,")
        continue
    hc = [float(host[t]["cpu_percent"] or 0) for t in ts]
    jc = [proc[t][0] for t in ts]
    jr = [proc[t][1] for t in ts]
    gc = [proc[t][2] for t in ts]
    ns = [float(host[t]["net_sent_kb_s"] or 0) for t in ts]
    nr = [float(host[t]["net_recv_kb_s"] or 0) for t in ts]
    mean = lambda xs: sum(xs) / len(xs)
    print(f"{name},{run},{len(ts)},{mean(hc):.1f},{max(hc):.1f},{mean(jc):.1f},{max(jc):.1f},"
          f"{max(jr):.0f},{mean(gc):.1f},{mean(ns):.0f},{mean(nr):.0f}")
