# Resource usage per node and run

One CSV per machine, produced on each node with `scripts/resource_summary.py results/run_windows.csv logs`
from the 1 s samples of `scripts/monitor.py`. `run_windows.csv` (this folder) holds the start and end of every run
(control-PC clock). CPU of the worker is the sum over its threads (100 = one core); host CPU is the
whole machine (0-100).

| File | Node | Notes |
|---|---|---|
| C_desktop.csv | C, control PC (gateway, load generator, worker in n3/n5) | |
| N1_fedora.csv | N1 | monitor stopped by an out-of-memory event between epoch 1797070240 and 1797070557 (A-n4-crash2-r3 partial, A-n5-exp-r1 missing) |
| N2_macbookair.csv | N2 | |
| N3_asus.csv | N3 | its clock was ~186 s behind the control PC; windows shifted by -186 000 ms before summarising |
| N4_macbookpro.csv | N4 | |

Rows with worker CPU 0 belong to runs in which that node had no worker (scale-down configurations).
