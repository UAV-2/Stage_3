# Protocolo de los experimentos

## 1. La pregunta

Para nuestro buscador, con un corpus de libros reales de Gutenberg y búsquedas concurrentes,
**¿qué diseño conviene adoptar: copias locales completas del índice (A) o un índice distribuido
en memoria (B)?** Se compara:

- latencia y throughput de búsqueda (media, p95, máximo, errores);
- velocidad de ingesta e indexación y **frescura** (tiempo hasta que una actualización se ve);
- memoria, CPU y red de cada nodo, incluido el coste de las copias de los datos;
- comportamiento ante caídas: interrupciones del servicio, recuperación y pérdida de datos.

## 2. Lo que se mantiene igual en las dos versiones

| Control | Valor |
|---|---|
| Corpus | Libros 1-100 de Gutenberg, copiados en `cache/` de cada ordenador (`SOURCE=local:cache`, `SOURCE_DELAY_MS=1000` para imitar el ritmo de descarga) |
| Tokenización, ranking y API | Las mismas (código común, `common/`) |
| Consultas | Las 14 de `LoadGen.DEFAULT_QUERIES` (o `--queries`), con los mismos resultados esperados (`tools expected`) |
| Hilos | `HTTP_THREADS`=32, `INGEST_THREADS`=2, `INDEX_THREADS`=2 |
| Lotes y reservas | `PUBLISH_BATCH`=25, `PUBLISH_INTERVAL_MS`=2000, `LEASE_MS`=30000 |
| Copias de seguridad | `DOC_BACKUPS`=1, `INDEX_BACKUPS`=1, `TASK_BACKUPS`=2 (anotar si se cambian) |
| Gateway | El mismo, con la misma comprobación de readiness (1 s) y 1 reintento |
| Carga | Clientes en bucle cerrado, 5 s de calentamiento + 30 s de medida, 3 repeticiones |
| Ordenadores | Los mismos para A y B, con la misma memoria por proceso (`WORKER_HEAP`=2g) |

**Única diferencia:** dónde está el índice y dónde se calcula la consulta (`DESIGN`). Antes de
comparar velocidades, `verify` comprueba que las dos versiones devuelven los mismos resultados para
el mismo estado publicado.

Diferencias que no se pueden evitar y hay que contar en el informe: en A cada nodo de búsqueda
guarda una copia completa (más disco y memoria, más red al publicar); en B cada consulta usa la
red, así que el resultado depende más de la red del laboratorio.

## 3. Ordenadores y configuraciones

Cinco ordenadores físicos en la misma red local (el router de casa; el de control, por cable si se
puede, y los portátiles por wifi). Sistemas mezclados: Windows (Git Bash) y macOS.

| Nodo | Ordenador | Qué lleva |
|---|---|---|
| C | Sobremesa Windows | Control: gateway, herramientas (`experiment.sh`, `chaos.sh`) y monitor. Worker solo en la configuración n5 |
| N1 | Portátil Windows 1 | Worker. Es `WORKER_URL`: no se tumba nunca |
| N2 | MacBook 1 | Worker |
| N3 | Portátil Windows 2 | Worker (se tumba en la prueba de 2 nodos) |
| N4 | MacBook 2 | Worker (se tumba en las pruebas de 1 y 2 nodos) |

| Configuración | Workers | Ejecuciones |
|---|---|---|
| Base (n2) | N1, N2 | A y B, 3 repeticiones cada una |
| Escalado 1 (n3) | N1, N2, N3 | A y B, 3 repeticiones |
| Escalado 2 (n4) | N1, N2, N3, N4 | A y B, 3 repeticiones + pruebas de caídas |
| Escalado 3 (n5) | N1-N4 y C | A y B, 3 repeticiones. C también genera la carga: anotarlo en el informe |

Apuntar en el informe el modelo, CPU, memoria y sistema de cada ordenador y cómo está conectado
(cable o wifi). En B cada consulta usa la red, así que el wifi le afecta más que a A.

**Nombres de las ejecuciones** (run id): `<diseño>-n<workers>-<tipo>-r<repetición>`, por ejemplo
`A-n3-exp-r1`, `B-n4-crash1-r2`, `A-n4-crash2-r1`.

## 4. Pasos

Una vez por sesión, en cada ordenador: `python3 scripts/monitor.py --run-id sesion --out logs`
(Windows: `py`) en una ventana que se deja abierta. Cada run se recorta después con
`started_at`/`finished_at` de su `results/<run>/run.csv`.

Para cada diseño (primero A, luego B):

1. Arrancar `bash scripts/node.sh start-worker a` en N1 y N2, y `bash scripts/node.sh start-gateway a` en C.
2. Comprobar: `curl $GATEWAY_URL/gateway/pool` con todas las instancias en `READY`.
3. Desde C: `bash scripts/experiment.sh a A-n2-exp-r1 1-100 1,4,16,32`, y lo mismo con `r2` y `r3`.
4. Arrancar el worker en N3 (sin parar los demás; `experiment.sh` vacía el clúster en cada run) y
   repetir con `A-n3-exp-r1..r3`; después N4 (`A-n4-...`), las pruebas de caídas (sección 6) y C (`A-n5-...`).
5. `bash scripts/node.sh stop` en todos y volver a empezar con `b`.

Al acabar, cada ordenador entrega su carpeta `logs/` (recursos, sucesos y logs de cada proceso).

## 5. Medidas (sección 4.2 del enunciado)

| Medida | De dónde sale |
|---|---|
| Ingesta (libros guardados/s, con punto final explícito) | `pipeline.csv`: `ingest_docs_s`; fin = todas las tareas INGEST en DONE o FAILED |
| Indexación (libros/s y postings/s, la misma unidad en A y B) | `pipeline.csv`: `searchable_docs_s`, `postings_s`; fin = una tarea INDEX en DONE por libro |
| Búsqueda (consultas correctas/s, media, p95, máximo, errores y timeouts) | `search_summary.csv` |
| Frescura | `freshness.csv`: `freshness_ms` por instancia lista |
| Recursos por nodo (CPU, memoria, red) | `logs/resources_<host>.csv` de cada ordenador; datos propios y copias de cada nodo en `cluster_*.json` (`local_data`) |
| Recuperación | `faults.csv` + `routing.json` + `search_timeline.csv` + `tasks_<run>-during.csv` + `verify_<run>.json` |

## 6. Caídas (caos)

Antes de cada prueba: clúster sano (todas las instancias `READY`), expectativa escrita y
procedimiento para restaurar. Nunca se tumba C (gateway) ni N1 (`WORKER_URL`). Se hacen con la
configuración n4.

| Escenario | Cómo (desde C) | Expectativa (con 1 copia de seguridad) |
|---|---|---|
| 1 nodo (obligatorio en A y B) | `CRASH_NODES=<ip N4> bash scripts/chaos.sh a A-n4-crash1-r1 120`. A los 30 s el worker de N4 muere de golpe; a los 75 s el script pide restaurarlo y en N4 se ejecuta `bash scripts/node.sh start-worker a` | Sin interrupción de las búsquedas (el gateway reintenta en otra instancia); tareas retomadas a los 30 s; sin pérdida de datos |
| 2 nodos a la vez (prueba de límite) | `CRASH_NODES=<ip N3>,<ip N4> bash scripts/chaos.sh a A-n4-crash2-r1 120` | A: sin interrupción; los datos que solo estaban en esos dos nodos vuelven cuando se restauran (copia en disco). B: pueden faltar postings y algunas consultas salir incompletas hasta restaurar. Opcional: repetir con `DOC_BACKUPS=2 INDEX_BACKUPS=2` |
| Nodo sin red (opcional) | Apagar el wifi de N4 durante la prueba (`bash scripts/mark.sh <run> "wifi apagado"`), volver a encenderlo y reiniciar su worker | Como el de 1 nodo |
| Restaurar y repetir | Cada escenario 3 veces (`r1`, `r2`, `r3`) | Mismas cifras dentro del ruido |

Para cada diseño hay que poder decir, enlazado a los ficheros: cuántas caídas simultáneas se
probaron, qué ejecuciones no tuvieron ninguna interrupción (0 errores en `search_timeline.csv`) y
cuáles no perdieron datos (`verify_<run>.json` con `ok: true`). Distinguir lo que estuvo
inaccesible un rato de lo que se perdió para siempre.

## 7. Guion del vídeo (4-7 minutos)

1. Los cinco ordenadores y `bash scripts/node.sh status` en cada uno (instancias en hosts distintos).
2. `curl $WORKER_URL/admin/cluster` y `curl $GATEWAY_URL/gateway/pool`: miembros, particiones e instancias listas.
3. Una carga representativa (`tools load`) y la matriz nodo × tarea (`/admin/matrix`).
4. Cambiar el rol de un worker en caliente (`POST /admin/roles`) y ver el cambio en el gateway.
5. Caída controlada de un nodo con carga: el gateway lo saca del grupo, las búsquedas siguen, otro worker
   retoma sus tareas; volver a arrancarlo y ver cómo entra de nuevo.
6. `verify`: comprobación de los datos después de la caída.
7. Lo mismo, más corto, con el otro diseño.

En cada parte, decir el run id que se está mostrando.
