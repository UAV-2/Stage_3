package es.ulpgc.bigdata.searchengine.worker;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.LocalMapStats;
import com.hazelcast.multimap.LocalMultiMapStats;
import com.hazelcast.multimap.MultiMap;
import com.hazelcast.partition.Partition;
import es.ulpgc.bigdata.searchengine.common.http.ApiException;
import es.ulpgc.bigdata.searchengine.common.http.ServiceServer;
import es.ulpgc.bigdata.searchengine.common.search.SearchQuery;
import es.ulpgc.bigdata.searchengine.worker.cluster.Names;
import es.ulpgc.bigdata.searchengine.worker.cluster.Registry;
import es.ulpgc.bigdata.searchengine.common.cluster.WorkerInfo;
import es.ulpgc.bigdata.searchengine.worker.index.Manifest;
import es.ulpgc.bigdata.searchengine.worker.roles.RoleManager;
import es.ulpgc.bigdata.searchengine.common.search.IndexView;
import es.ulpgc.bigdata.searchengine.worker.search.SearchAudit;
import es.ulpgc.bigdata.searchengine.common.search.SearchEngine;
import es.ulpgc.bigdata.searchengine.worker.store.Document;
import es.ulpgc.bigdata.searchengine.worker.store.DocumentStore;
import es.ulpgc.bigdata.searchengine.worker.tasks.Task;
import es.ulpgc.bigdata.searchengine.worker.tasks.TaskStore;
import io.javalin.Javalin;
import io.javalin.http.Context;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * API HTTP interna del worker. No es la API pública: el front-end entra por el gateway
 * (/api/search -> /search de un worker listo).
 *
 * Búsqueda (la llama el gateway):  GET /search, GET /books/{id}, GET /search/filters
 * Salud (la usa el gateway):       GET /health (vivo), GET /ready (puede buscar), GET /status
 * Administración (operadores y scripts de los experimentos):
 *   POST /admin/ingest?from=&count= | ?ids=     crea tareas de ingesta
 *   POST /admin/documents?book_id=N             sube un libro directamente (sondas de frescura)
 *   POST /admin/roles?worker=&roles=            cambia los roles de un worker
 *   POST /admin/reset?confirm=yes               vacía el clúster entre experimentos
 *   POST /admin/crash?confirm=yes               este worker muere de golpe (pruebas de fallos)
 *   GET  /admin/tasks, /admin/tasks/list, /admin/tasks/{id}
 *   GET  /admin/workers, /admin/matrix, /admin/cluster, /admin/placement, /admin/index,
 *        /admin/documents/checksums
 */
final class WorkerApi {
    private final WorkerConfig wc;
    private final HazelcastInstance hz;
    private final TaskStore tasks;
    private final DocumentStore documents;
    private final RoleManager roles;
    private final IndexView view;
    private final SearchEngine engine;
    private final SearchAudit audit;
    private final Registry registry;
    private final Runnable resetAll;

    WorkerApi(WorkerConfig wc, HazelcastInstance hz, TaskStore tasks, DocumentStore documents, RoleManager roles,
              IndexView view, SearchEngine engine, SearchAudit audit, Registry registry, Runnable resetAll) {
        this.wc = wc;
        this.hz = hz;
        this.tasks = tasks;
        this.documents = documents;
        this.roles = roles;
        this.view = view;
        this.engine = engine;
        this.audit = audit;
        this.registry = registry;
        this.resetAll = resetAll;
    }

    void register(Javalin app) {
        app.get("/health", ctx -> ctx.json(Map.of("status", "up", "worker_id", wc.workerId())));
        app.get("/ready", this::ready);

        app.get("/search", ctx -> {
            requireSearch();
            ctx.json(engine.search(SearchQuery.parse(params(ctx))));
            audit.record(ctx.header("X-Request-Id"));
        });
        app.get("/books/{book_id}", ctx -> {
            requireSearch();
            ctx.json(engine.bookDetails(ServiceServer.pathInt(ctx, "book_id")));
            audit.record(ctx.header("X-Request-Id"));
        });
        app.get("/search/filters", ctx -> {
            requireSearch();
            ctx.json(engine.filters());
            audit.record(ctx.header("X-Request-Id"));
        });

        app.post("/admin/ingest", this::createIngestTasks);
        app.post("/admin/documents", this::uploadDocument);
        app.post("/admin/roles", ctx -> {
            String worker = Optional.ofNullable(ctx.queryParam("worker")).orElse(wc.workerId());
            String r = ctx.queryParam("roles");
            if (r == null) throw ApiException.badRequest("MISSING_ROLES", "Falta 'roles' (por ejemplo ingest,index,search o none)");
            ctx.json(Map.of("worker_id", worker, "roles", roles.assign(worker, r)));
        });
        app.get("/admin/roles", ctx -> ctx.json(roles.allAssignments()));
        app.post("/admin/reset", ctx -> {
            if (!"yes".equals(ctx.queryParam("confirm")))
                throw ApiException.badRequest("CONFIRM_REQUIRED", "Añade ?confirm=yes: borra todos los datos del clúster");
            resetAll.run();
            ctx.json(Map.of("reset", true));
        });
        // Pruebas de fallos: el proceso muere de golpe, sin avisar al clúster ni ejecutar los
        // shutdown hooks (como un kill -9). Así el ordenador de control tumba un nodo a una hora exacta.
        app.post("/admin/crash", ctx -> {
            if (!"yes".equals(ctx.queryParam("confirm")))
                throw ApiException.badRequest("CONFIRM_REQUIRED", "Añade ?confirm=yes: este worker se detiene de golpe");
            long at = System.currentTimeMillis();
            System.out.println("CRASH solicitado desde " + ctx.ip() + " (epoch_ms " + at + "): el proceso termina sin despedirse");
            ctx.json(Map.of("worker_id", wc.workerId(), "crash_at", at));
            new Thread(() -> {
                try { Thread.sleep(150); } catch (InterruptedException ignored) { }
                Runtime.getRuntime().halt(137);
            }, "crash").start();
        });
        app.get("/admin/tasks", ctx -> ctx.json(tasks.summary()));
        app.get("/admin/tasks/list", ctx -> ctx.json(tasks.list(ctx.queryParam("type"), ctx.queryParam("state"))));
        app.get("/admin/tasks/{id}", ctx -> {
            Task t = tasks.get(ctx.pathParam("id"));
            if (t == null) throw ApiException.notFound("TASK_NOT_FOUND", "No existe la tarea " + ctx.pathParam("id"));
            ctx.json(t);
        });
        app.get("/admin/workers", ctx -> ctx.json(registry.list()));
        app.get("/admin/matrix", ctx -> ctx.json(matrix()));
        app.get("/admin/cluster", ctx -> ctx.json(cluster()));
        app.get("/admin/placement", this::placement);
        app.get("/admin/index", ctx -> ctx.json(index("true".equals(ctx.queryParam("books")))));
        app.get("/admin/documents/checksums", ctx -> ctx.json(documents.checksums()));
    }

    private void requireSearch() {
        if (!roles.roles().contains("search"))
            throw new ApiException(503, "ROLE_DISABLED", "El worker " + wc.workerId() + " no tiene el rol search");
        IndexView.Readiness r = view.readiness();
        if (!r.ready()) throw new ApiException(503, "NOT_READY", "El worker " + wc.workerId() + " no está listo: " + r.reason());
    }

    private void ready(Context ctx) {
        IndexView.Readiness r = roles.roles().contains("search")
                ? view.readiness() : new IndexView.Readiness(false, "SEARCH_ROLE_DISABLED", -1, -1, 0);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ready", r.ready());
        body.put("reason", r.reason());
        body.put("worker_id", wc.workerId());
        body.put("design", wc.design());
        body.put("local_version", r.localVersion());
        body.put("cluster_version", r.clusterVersion());
        body.put("lag_ms", r.lagMs());
        ctx.status(r.ready() ? 200 : 503).json(body);
    }

    private void createIngestTasks(Context ctx) {
        List<Integer> ids = new ArrayList<>();
        String list = ctx.queryParam("ids");
        if (list != null) {
            for (String s : list.split(",")) if (!s.isBlank()) ids.add(Integer.parseInt(s.trim()));
        } else {
            int from = Integer.parseInt(Optional.ofNullable(ctx.queryParam("from")).orElse("1"));
            int count = Integer.parseInt(Optional.ofNullable(ctx.queryParam("count")).orElse("10"));
            for (int i = 0; i < count; i++) ids.add(from + i);
        }
        int created = 0;
        for (int id : ids) if (tasks.create(Task.INGEST, id)) created++;
        ctx.json(Map.of("requested", ids.size(), "created", created, "created_by", wc.workerId()));
    }

    /** Sube un libro (texto de Gutenberg en el cuerpo) y crea su tarea de indexación. */
    private void uploadDocument(Context ctx) {
        int bookId = Integer.parseInt(Optional.ofNullable(ctx.queryParam("book_id"))
                .orElseThrow(() -> ApiException.badRequest("MISSING_BOOK_ID", "Falta book_id")));
        byte[] raw = ctx.bodyAsBytes();
        Document d = DocumentStore.parse(bookId, raw, wc.workerId(), wc.host())
                .orElseThrow(() -> new ApiException(422, "INVALID_BOOK_FORMAT", "El texto no tiene las marcas START/END de Gutenberg"));
        documents.put(d, raw);
        tasks.create(Task.INDEX, bookId);
        ctx.json(Map.of("book_id", bookId, "stored_by", wc.workerId(), "sha256", d.sha256, "index_task", Task.id(Task.INDEX, bookId)));
    }

    /** Matriz nodo x tarea: qué ha hecho cada worker, con un identificador de ejemplo. */
    private List<Map<String, Object>> matrix() {
        Map<String, Map<String, Object>> rows = new TreeMap<>();
        for (WorkerInfo w : registry.list()) row(rows, w.workerId, w.host).put("roles_now", w.roles);
        for (Task t : tasks.list(null, Task.DONE)) {
            if (t.doneBy == null) continue;
            Map<String, Object> r = row(rows, t.doneBy, t.doneHost);
            String key = t.type.toLowerCase();
            r.merge(key + "_done", 1, (a, b) -> (Integer) a + (Integer) b);
            r.putIfAbsent(key + "_example_task", t.id);
        }
        IMap<String, SearchAudit.Stats> searches = hz.getMap(Names.SEARCH_AUDIT);
        for (SearchAudit.Stats s : searches.values()) {
            Map<String, Object> r = row(rows, s.workerId(), s.host());
            r.put("search_served", s.served());
            r.put("search_example_request", s.lastRequests().isEmpty() ? null : s.lastRequests().get(0));
        }
        return new ArrayList<>(rows.values());
    }

    private static Map<String, Object> row(Map<String, Map<String, Object>> rows, String worker, String host) {
        return rows.computeIfAbsent(worker, k -> {
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("worker_id", worker);
            r.put("host", host);
            return r;
        });
    }

    /** Miembros del clúster y cuántas particiones es dueño cada uno. */
    private Map<String, Object> cluster() {
        Map<String, Object> out = new LinkedHashMap<>();
        Map<String, Integer> owned = new TreeMap<>();
        for (Partition p : hz.getPartitionService().getPartitions()) {
            Member m = p.getOwner();
            owned.merge(m == null ? "(sin dueño)" : label(m), 1, Integer::sum);
        }
        List<Map<String, Object>> members = new ArrayList<>();
        for (Member m : hz.getCluster().getMembers()) {
            Map<String, Object> mm = new LinkedHashMap<>();
            mm.put("worker_id", m.getAttribute("workerId"));
            mm.put("address", m.getAddress().toString());
            mm.put("uuid", m.getUuid().toString());
            mm.put("local", m.localMember());
            mm.put("partitions_owned", owned.getOrDefault(label(m), 0));
            members.add(mm);
        }
        out.put("design", wc.design());
        out.put("cluster_name", wc.clusterName());
        out.put("cluster_state", hz.getCluster().getClusterState().toString());
        out.put("cluster_safe", hz.getPartitionService().isClusterSafe());
        out.put("members", members);
        out.put("partitions", hz.getPartitionService().getPartitions().size());
        out.put("backups", Map.of("documents", wc.docBackups(), "index", wc.indexBackups(), "tasks", Math.max(1, wc.taskBackups())));
        out.put("sizes", Map.of("documents", documents.size(), "tasks", tasks.summary().get("total"),
                "segments", hz.getMap(Names.SEGMENTS).size(), "postings_values", hz.getMultiMap(Names.POSTINGS).size(),
                "metadata", hz.getMap(Names.METADATA).size()));
        out.put("index", index(false));
        return out;
    }

    private static String label(Member m) {
        Object w = m.getAttribute("workerId");
        return (w == null ? "?" : w) + "@" + m.getAddress();
    }

    /** En qué miembro está la partición de un término (diseño B) o de un libro. */
    private void placement(Context ctx) {
        String term = ctx.queryParam("term");
        String book = ctx.queryParam("book");
        if (term == null && book == null) throw ApiException.badRequest("MISSING_KEY", "Usa ?term=... o ?book=N");
        Object key = term != null ? term : Integer.valueOf(book);
        Partition p = hz.getPartitionService().getPartition(key);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("key", key);
        out.put("structure", term != null ? Names.POSTINGS : Names.DOCUMENTS);
        out.put("partition_id", p.getPartitionId());
        out.put("owner", p.getOwner() == null ? null : label(p.getOwner()));
        out.put("backup_count", term != null ? wc.indexBackups() : wc.docBackups());
        out.put("note", "Las copias de seguridad están en otros miembros distintos del dueño");
        ctx.json(out);
    }

    private Map<String, Object> index(boolean withBooks) {
        IMap<String, Manifest> manifests = hz.getMap(Names.MANIFEST);
        Manifest m = manifests.get(Names.MANIFEST_KEY);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("version", m == null ? 0 : m.version);
        out.put("books_published", m == null ? 0 : m.books.size());
        out.put("segments", m == null ? 0 : m.segments.size());
        out.put("updated_at", m == null ? null : m.updatedAt);
        out.put("updated_by", m == null ? null : m.updatedBy);
        if (withBooks) out.put("books", m == null ? Map.of() : new TreeMap<>(m.books));
        return out;
    }

    /** Datos de este nodo: entradas propias y copias de seguridad de cada estructura. */
    Map<String, Object> localData() {
        Map<String, Object> out = new LinkedHashMap<>();
        for (String name : List.of(Names.DOCUMENTS, Names.SEGMENTS, Names.METADATA, Names.TASKS)) {
            LocalMapStats s = hz.getMap(name).getLocalMapStats();
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("owned_entries", s.getOwnedEntryCount());
            m.put("backup_entries", s.getBackupEntryCount());
            m.put("owned_bytes", s.getOwnedEntryMemoryCost());
            m.put("backup_bytes", s.getBackupEntryMemoryCost());
            out.put(name, m);
        }
        MultiMap<String, Long> postings = hz.getMultiMap(Names.POSTINGS);
        LocalMultiMapStats ps = postings.getLocalMultiMapStats();
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("owned_entries", ps.getOwnedEntryCount());
        m.put("backup_entries", ps.getBackupEntryCount());
        out.put(Names.POSTINGS, m);
        return out;
    }

    private static Map<String, String> params(Context ctx) {
        Map<String, String> p = new HashMap<>();
        ctx.queryParamMap().forEach((k, v) -> {
            if (!v.isEmpty()) p.put(k, v.get(0));
        });
        return p;
    }
}
