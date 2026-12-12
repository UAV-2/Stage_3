package es.ulpgc.bigdata.searchengine.worker.index;

import es.ulpgc.bigdata.searchengine.common.BookMetadata;
import es.ulpgc.bigdata.searchengine.common.HeaderParser;
import es.ulpgc.bigdata.searchengine.common.Tokenizer;
import es.ulpgc.bigdata.searchengine.worker.WorkerConfig;
import es.ulpgc.bigdata.searchengine.worker.roles.RoleRunner;
import es.ulpgc.bigdata.searchengine.worker.store.Document;
import es.ulpgc.bigdata.searchengine.worker.store.DocumentStore;
import es.ulpgc.bigdata.searchengine.worker.tasks.Task;
import es.ulpgc.bigdata.searchengine.worker.tasks.TaskStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Rol de indexación. Cada hilo:
 *   1. reserva una tarea INDEX (solo existen para libros que ya están completos en el datalake);
 *   2. lee el libro del datalake distribuido, venga del nodo que venga;
 *   3. saca los metadatos del header y cuenta los términos del body;
 *   4. lo prepara en el índice del diseño elegido (A o B).
 * Un hilo publicador hace buscables los libros preparados cada PUBLISH_INTERVAL_MS o cada
 * PUBLISH_BATCH libros, y solo entonces marca sus tareas como hechas: "hecha" significa
 * "ya se puede buscar". Si este worker muere antes, las reservas caducan y otro las repite.
 */
public final class IndexRunner extends RoleRunner {
    private static final Logger LOG = LoggerFactory.getLogger(IndexRunner.class);

    private record Pending(String taskId, int bookId, long postings) {}

    private final WorkerConfig wc;
    private final TaskStore tasks;
    private final DocumentStore documents;
    private final IndexBackend backend;
    private final Tokenizer tokenizer;
    private final Object lock = new Object();
    private final List<Pending> pending = new ArrayList<>();
    private long oldestPendingAt;
    private volatile boolean stopped;
    private final AtomicLong publishes = new AtomicLong();
    private final AtomicLong postingsDone = new AtomicLong();
    private volatile PublishProcessor.Result lastPublish;

    public IndexRunner(WorkerConfig wc, TaskStore tasks, DocumentStore documents, IndexBackend backend, Tokenizer tokenizer) {
        super("index", wc.indexThreads(), wc.pollMs());
        this.wc = wc;
        this.tasks = tasks;
        this.documents = documents;
        this.backend = backend;
        this.tokenizer = tokenizer;
    }

    @Override
    public synchronized void start() {
        super.start();
        Thread publisher = new Thread(this::publishLoop, "index-publisher");
        publisher.setDaemon(true);
        publisher.start();
    }

    @Override
    protected boolean step() throws Exception {
        synchronized (lock) {
            if (pending.size() >= 2 * wc.publishBatch()) return false; // esperar a que se publique
        }
        Optional<Task> claimed = tasks.claim(Task.INDEX, wc.workerId(), wc.host(), wc.leaseMs());
        if (claimed.isEmpty()) return false;
        Task t = claimed.get();
        Document doc = documents.get(t.bookId);
        if (doc == null) {
            tasks.release(t.id, wc.workerId(), "DOCUMENT_NOT_READY: el libro no está en el datalake", true, wc.maxAttempts());
            return true;
        }
        try {
            BookMetadata meta = HeaderParser.parse(t.bookId, doc.header);
            Map<String, Integer> tf = tokenizer.termFrequencies(doc.body);
            int postings = backend.stage(t.bookId, meta, tf);
            synchronized (lock) {
                if (pending.isEmpty()) oldestPendingAt = System.currentTimeMillis();
                pending.add(new Pending(t.id, t.bookId, postings));
                if (pending.size() >= wc.publishBatch()) lock.notifyAll();
            }
        } catch (Exception e) {
            errors.incrementAndGet();
            backend.discard(List.of(t.bookId));
            tasks.release(t.id, wc.workerId(), "INDEX_ERROR: " + e, true, wc.maxAttempts());
        }
        return true;
    }

    private void publishLoop() {
        while (!stopped) {
            List<Pending> batch = null;
            synchronized (lock) {
                long age = pending.isEmpty() ? 0 : System.currentTimeMillis() - oldestPendingAt;
                if (pending.size() >= wc.publishBatch() || (!pending.isEmpty() && age >= wc.publishIntervalMs())) {
                    batch = new ArrayList<>(pending);
                    pending.clear();
                } else {
                    try {
                        lock.wait(Math.max(50, wc.publishIntervalMs() / 4));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
            if (batch != null) publish(batch);
        }
    }

    private void publish(List<Pending> batch) {
        List<Integer> ids = batch.stream().map(Pending::bookId).toList();
        try {
            PublishProcessor.Result r = backend.publish(ids);
            for (Pending p : batch) tasks.complete(p.taskId(), wc.workerId(), wc.host(), p.postings());
            done.addAndGet(batch.size());
            publishes.incrementAndGet();
            postingsDone.addAndGet(batch.stream().mapToLong(Pending::postings).sum());
            lastPublish = r;
            LOG.info("Publicada la versión {}: {} libros nuevos, {} ya estaban", r.version(), r.added().size(), r.skipped().size());
        } catch (Exception e) {
            errors.incrementAndGet();
            LOG.warn("No se pudo publicar {} libros: {}", ids.size(), e.toString());
            backend.discard(ids);
            for (Pending p : batch) {
                try {
                    tasks.release(p.taskId(), wc.workerId(), "PUBLISH_ERROR: " + e, true, wc.maxAttempts());
                } catch (RuntimeException ignored) {
                    // si el clúster no responde, la reserva caducará y otro worker la repetirá
                }
            }
        }
    }

    @Override
    public void shutdown() {
        stopped = true;
        super.shutdown();
    }

    @Override
    public Map<String, Object> stats() {
        Map<String, Object> s = super.stats();
        synchronized (lock) {
            s.put("pending_publication", pending.size());
        }
        s.put("publishes", publishes.get());
        s.put("postings_published", postingsDone.get());
        PublishProcessor.Result r = lastPublish;
        s.put("last_published_version", r == null ? null : r.version());
        s.put("backend", backend.describe());
        return s;
    }
}
