# Arquitectura del Stage 3

## 1. Piezas

| Pieza | Qué es | Cuántas |
|---|---|---|
| **Worker** (`worker.jar`) | Trabajador de la aplicación. Puede ingerir, indexar y buscar; sus roles se asignan en caliente. Lleva dentro un miembro de Hazelcast, así que cada worker guarda una parte de los datos compartidos. | 1 por ordenador (mínimo 2 ordenadores) |
| **Gateway** (`gateway.jar`) | Infraestructura de apoyo: única entrada pública, descubrimiento, comprobaciones de readiness y balanceo. Se conecta a Hazelcast como cliente: no guarda datos ni hace tareas. | 1 (se pueden arrancar más en otros ordenadores) |
| **Hazelcast** | Estado compartido del clúster (mapas repartidos en 271 particiones con copias de seguridad). No es un proceso aparte: vive dentro de los workers. | Uno por diseño (`stage3-a`, `stage3-b`) |

```mermaid
flowchart LR
  FE["Front-end<br/>(cliente HTTP)"] -- "GET /api/search" --> GW["Gateway :8080<br/>descubrimiento + readiness"]
  subgraph C["Clúster (un worker por ordenador)"]
    W1["Worker nodo 1 :8081<br/>ingest · index · search"]
    W2["Worker nodo 2 :8081<br/>ingest · index · search"]
    W3["Worker nodo 3 :8081<br/>ingest · index · search"]
    HZ[("Hazelcast: tasks, documents,<br/>manifest, segments | postings,<br/>workers, assignments")]
    W1 --- HZ
    W2 --- HZ
    W3 --- HZ
  end
  GW -- "GET /search (solo a instancias listas)" --> W1 & W2 & W3
  GW -. "lee el registro de workers" .-> HZ
  W1 & W2 & W3 -- "descarga" --> GUT["Project Gutenberg"]
```

## 2. Estado compartido

| Estructura | Contenido | Escribe | Lee | Copias |
|---|---|---|---|---|
| `tasks` | Tareas `ingest-N` e `index-N` con estado, dueño y reserva | Todos los workers | Todos los workers | `TASK_BACKUPS` (2) |
| `documents` | Libros descargados (header, body, sha256) | Rol ingest | Rol index | `DOC_BACKUPS` (1) + copia en el disco del nodo que lo descargó, que lo vuelve a subir si el clúster lo pierde (cada 30 s) |
| `manifest` | Versión publicada: qué libros se pueden buscar y, en A, qué segmentos | Rol index (operación atómica) | Rol search | 2 |
| `segments` (A) | Segmentos del índice (postings + metadatos de sus libros) | Rol index | Rol search, que los copia a su disco | `INDEX_BACKUPS` (1) + una copia completa en cada nodo de búsqueda, que devuelve al clúster los que falten (cada 30 s) |
| `postings` (B) | Término → postings (bookId, tf) | Rol index | Rol search, por red | `INDEX_BACKUPS` (1) |
| `metadata` (B) | Metadatos de cada libro | Rol index | Rol search, por red | `INDEX_BACKUPS` (1) |
| `workers` | Registro de workers vivos (caduca a los 10 s sin latido) | Cada worker | Gateway | 1 |
| `assignments` | Roles de cada worker | Operador (`POST /admin/roles`) | El worker afectado | 2 |
| `search-audit` | Búsquedas atendidas por cada worker | Cada worker | Matriz nodo × tarea | 1 |

Hazelcast reparte cada mapa por el hash de la clave entre los miembros y guarda la copia de
seguridad de cada partición en **otro miembro**. Cuando un miembro cae, su copia de seguridad
pasa a ser la principal y se crea una copia nueva en otro miembro (rebalanceo).

## 3. Coordinación: cómo se encuentra, reserva, termina y retoma el trabajo

```mermaid
stateDiagram-v2
  [*] --> PENDING: POST /admin/ingest<br/>(o al terminar la ingesta: tarea INDEX)
  PENDING --> CLAIMED: un worker la reserva<br/>(EntryProcessor atómico, reserva LEASE_MS)
  CLAIMED --> DONE: el mismo worker la termina
  CLAIMED --> PENDING: error que se puede reintentar
  CLAIMED --> FAILED: no existe / sin formato / demasiados intentos
  CLAIMED --> CLAIMED: la reserva caduca (worker caído)<br/>y otro worker la vuelve a reservar
  DONE --> [*]
```

- **Encontrar trabajo**: cada hilo de un rol consulta el mapa `tasks` (índices por `type` y
  `state`) buscando tareas `PENDING` o con la reserva caducada.
- **Reservar**: con un `EntryProcessor`, que Hazelcast ejecuta en el miembro dueño de esa clave
  y de uno en uno. Dos workers nunca reservan la misma tarea a la vez.
- **Terminar**: la tarea pasa a `DONE` con el worker y el host que la hicieron (`doneBy`,
  `doneHost`). En INDEX, `DONE` significa **ya se puede buscar** (se marca después de publicar).
- **Retomar tras un fallo**: si un worker muere, sus reservas caducan a los `LEASE_MS` (30 s) y
  cualquier otro worker las vuelve a reservar. `claimedBy` guarda la historia (por ejemplo
  `w2@192.168.1.12,w3@192.168.1.13`). Las operaciones son idempotentes: repetir una ingesta o
  una indexación no duplica nada (el libro ya existe; el manifest ignora libros ya publicados).
- **Solo se indexa lo que está listo**: la tarea INDEX de un libro la crea el worker que lo
  ingirió **después** de guardarlo en `documents`.
- **Un worker nuevo** no necesita copiar ficheros: lee los libros de `documents` y el índice de
  `segments`/`postings`, que están en el clúster.

## 4. Diseño A: copias locales completas del índice

```mermaid
flowchart LR
  I["Rol index<br/>(cualquier worker)"] -- "1. segmento (1 bloque binario)" --> S[("segments<br/>+ copia de seguridad")]
  I -- "2. publica (atómico): versión+1,<br/>libros → segmento" --> M[("manifest")]
  M -. "aviso de cambio" .-> R1 & R2
  S -- "3. descarga lo que falta" --> R1["Rol search nodo 1<br/>copia local completa"]
  S -- "3. descarga lo que falta" --> R2["Rol search nodo 2<br/>copia local completa"]
```

- **Dónde está el índice**: cada nodo con el rol search tiene todos los segmentos en
  `DATA_DIR/replica/` y en memoria. El coste es una copia completa por nodo de búsqueda.
- **Cuándo es visible una actualización**: cuando el nodo de búsqueda tiene **todos** los
  segmentos de la nueva versión del manifest; entonces cambia a ella de golpe. Cada libro cuenta
  solo desde el segmento con el que se publicó, así que un libro indexado dos veces no se duplica.
- **Consulta**: sin red; todo sale de la copia local.
- **Readiness** (`GET /ready` = 200): tiene una versión cargada, ha hablado con el clúster hace
  menos de `MAX_STALE_MS` (30 s) y no lleva más de `MAX_LAG_MS` (10 s) sin cargar una versión
  publicada más nueva. Si el clúster entero cae, sigue respondiendo con su copia hasta 30 s.

## 5. Diseño B: índice distribuido en memoria

```mermaid
flowchart LR
  I["Rol index"] -- "putAll: término → (bookId, tf)" --> P[("postings (MultiMap)<br/>partición = hash(término)<br/>dueño + copia de seguridad")]
  I -- "metadatos" --> MD[("metadata")]
  I -- "publica (atómico)" --> M[("manifest")]
  Q["Rol search (cualquier nodo)"] -- "get(término) → miembro dueño" --> P
  Q -- "getAll(libros)" --> MD
  M -. "aviso de cambio" .-> Q
```

- **Dónde está el índice**: un solo índice lógico; cada término vive en una partición (según su
  hash) cuyo dueño es un miembro y cuya copia de seguridad está en otro.
  `GET /admin/placement?term=whale` dice la partición y el miembro dueño, y `/status` muestra
  cuántas entradas propias y de copia guarda cada nodo.
- **Cuándo es visible una actualización**: el indexador escribe todos los postings del libro y
  después lo publica en el manifest; la búsqueda ignora los libros que no están publicados en
  su versión. El aviso de cambio del manifest llega a todos los nodos casi al instante.
- **Consulta**: una lectura por red por término (al miembro dueño de su partición) y otra para
  los metadatos de la página.
- **Readiness**: el miembro está en un clúster `ACTIVE` y ha leído el manifest hace menos de
  `MAX_STALE_MS`. Sin clúster no puede responder: no tiene copia propia.

## 6. Descubrimiento, readiness y enrutado

1. Cada worker publica su entrada en `workers` cada 2 s con caducidad de 10 s (URL, host, roles,
   hilos). Una instancia nueva o sustituida aparece sola; una caída desaparece a los 10 s.
2. El gateway lee el registro cada segundo (`DISCOVERY_MS`) y llama a `GET /ready` de cada worker
   con el rol search. Solo las que responden 200 entran en el **grupo de enrutado**.
3. Las consultas se reparten por turnos entre el grupo. Si la instancia elegida falla (no responde,
   timeout o 5xx), sale del grupo **en ese momento** y la consulta se repite en otra (`RETRIES`=1):
   las búsquedas son de solo lectura, así que repetirlas es seguro.
4. Cada cambio del grupo queda en `logs/routing-<gateway>.jsonl` y en `GET /gateway/routing`
   (`DISCOVERED`, `READY`, `NOT_READY`, `UNREACHABLE`, `REMOVED_AFTER_ERROR`, `LEFT`). Cada respuesta
   lleva `X-Request-Id`, `X-Backend` y `X-Attempts`.

Traducción de rutas del gateway: `/api/search` → `/search`, `/api/books/{id}` → `/books/{id}`,
`/api/search/filters` → `/search/filters`. Las rutas `/health`, `/ready`, `/status` y `/admin/*`
de los workers no se publican en el gateway.

## 7. Réplicas e hilos

| Componente | Réplicas (procesos) | Hilos por proceso |
|---|---|---|
| Worker | 1 por ordenador | `HTTP_THREADS` (32, pool de Jetty), `INGEST_THREADS` (2), `INDEX_THREADS` (2) + 1 publicador, 1 hilo de sincronización de la réplica (A) o de lectura del manifest (B), latido del registro; más los hilos internos de Hazelcast |
| Gateway | 1 | `HTTP_THREADS` (64), 8 hilos de comprobación de salud, 1 de descubrimiento |

Cada worker descarga como mucho 1 libro por segundo de Gutenberg (`SOURCE_DELAY_MS`), así que la
ingesta crece con el número de ordenadores.

## 8. Fallos y dependencias

| Fallo | Diseño A | Diseño B |
|---|---|---|
| Cae 1 nodo (con 1 copia de seguridad) | Las búsquedas siguen en los demás (copias locales). Sus tareas se retoman a los 30 s. Ningún dato se pierde: su parte de `documents` y `segments` sigue en las copias. | Igual para tareas y libros. Los postings de las particiones de ese nodo se sirven desde su copia de seguridad, que pasa a principal. |
| Caen 2 nodos a la vez (1 copia) | Las particiones cuyo dueño y copia estaban en esos dos nodos dejan de estar en memoria. Los libros vuelven al clúster desde el disco del nodo que los descargó (en ≤ 30 s si sigue vivo; al volver, si era uno de los caídos). Los segmentos perdidos los devuelve cualquier nodo de búsqueda vivo, porque todos tienen la copia completa, y la búsqueda no se interrumpe. Las tareas tienen 2 copias y no se pierden. | Igual para libros y tareas. Los postings de esas particiones se pierden: las consultas devuelven resultados incompletos hasta reindexar esos libros. **Prueba de límite**: es la diferencia de durabilidad entre los dos diseños. |
| Cae el gateway | Sin entrada pública hasta que se reinicia (o se usa un segundo gateway). Los workers siguen trabajando. | Igual. |
| Red partida en dos | Hazelcast no tiene quórum configurado: cada mitad puede seguir como clúster propio (split-brain) y se vuelven a unir al reconectar. **Prueba de límite.** | Igual. |

Componentes de los que el clúster sigue dependiendo aunque todos los servicios estén
replicados: el **estado de Hazelcast** (si se pierden más nodos que copias, se pierden datos de
coordinación), el **gateway** (si solo hay uno) y la red del laboratorio.

## 9. Qué cambia respecto al Stage 2

| Stage 2 (un ordenador) | Stage 3 (clúster) |
|---|---|
| Ficheros locales + `FileLock` | Mapas de Hazelcast + operaciones atómicas en el miembro dueño |
| Control Module que orquesta (punto único de fallo) | Cola de tareas compartida con reservas que caducan; no hay orquestador |
| Un servicio por responsabilidad | Un único worker que puede hacer las tres cosas |
| Lista fija de réplicas | Registro con caducidad + gateway que comprueba la readiness |
| Segmento = una carpeta con un fichero por término (cuello de botella) | Segmento = un solo bloque binario comprimido |
