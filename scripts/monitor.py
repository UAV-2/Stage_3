#!/usr/bin/env python3
"""Recursos de ESTE nodo mientras dura un experimento: CPU, memoria y red del host y de cada
proceso del Stage 3 (worker.jar y gateway.jar). Se lanza en cada ordenador del clúster.

    python3 scripts/monitor.py --run-id sesion --out logs      (en Windows: py scripts/monitor.py ...)

Se deja en marcha en una ventana durante toda la sesión y se para con Ctrl+C. Para cada run,
las filas se recortan con started_at / finished_at de results/<run>/run.csv.

Escribe results/<run>/resources_<host>.csv con una fila por segundo y proceso:
    epoch_s, run_id, host, process, pid, cpu_percent, rss_mb, net_sent_kb_s, net_recv_kb_s
La fila "HOST" es el ordenador entero (CPU en % de todos los núcleos, memoria usada y red).
Necesita psutil (pip install psutil).
"""
import argparse
import csv
import signal
import socket
import time
from pathlib import Path

import psutil

running = True


def stop(*_):
    global running
    running = False


def stage3_processes():
    out = {}
    for p in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            if "java" not in (p.info["name"] or "").lower():  # no los bash/nohup que lo lanzan
                continue
            cmd = " ".join(p.info["cmdline"] or [])
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
        for jar in ("worker.jar", "gateway.jar"):
            if jar in cmd:
                out[p.info["pid"]] = (jar.replace(".jar", ""), p)
    # en Windows, el java.exe de "javapath" es un lanzador que arranca otro java.exe: se cuenta
    # solo el proceso hijo, que es la JVM de verdad
    parents = set()
    for pid, (_, p) in out.items():
        try:
            parents.add(p.ppid())
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    return {pid: v for pid, v in out.items() if pid not in parents}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--interval", type=float, default=1.0)
    a = ap.parse_args()
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    host = socket.gethostname()
    out = Path(a.out) / f"resources_{host}.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    fresh = not out.exists()
    with out.open("a", newline="") as f:
        w = csv.writer(f)
        if fresh:
            w.writerow(["epoch_s", "run_id", "host", "process", "pid", "cpu_percent", "rss_mb", "net_sent_kb_s", "net_recv_kb_s"])
        psutil.cpu_percent(None)
        procs = stage3_processes()
        for _, p in procs.values():
            p.cpu_percent(None)
        net0 = psutil.net_io_counters()
        t0 = time.time()
        while running:
            time.sleep(a.interval)
            now = time.time()
            dt = now - t0
            net = psutil.net_io_counters()
            sent = (net.bytes_sent - net0.bytes_sent) / 1024 / dt
            recv = (net.bytes_recv - net0.bytes_recv) / 1024 / dt
            net0, t0 = net, now
            mem = psutil.virtual_memory()
            w.writerow([int(now), a.run_id, host, "HOST", "", psutil.cpu_percent(None),
                        round((mem.total - mem.available) / 1048576, 1), round(sent, 1), round(recv, 1)])
            for pid, (kind, p) in list(procs.items()):
                try:
                    w.writerow([int(now), a.run_id, host, kind, pid, p.cpu_percent(None),
                                round(p.memory_info().rss / 1048576, 1), "", ""])
                except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                    procs.pop(pid)
            for pid, val in stage3_processes().items():  # procesos que arrancan durante la medida
                if pid not in procs:
                    procs[pid] = val
                    val[1].cpu_percent(None)
            f.flush()


if __name__ == "__main__":
    main()
