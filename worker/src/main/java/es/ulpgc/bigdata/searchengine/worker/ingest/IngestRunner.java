package es.ulpgc.bigdata.searchengine.worker.ingest;

import es.ulpgc.bigdata.searchengine.worker.WorkerConfig;
import es.ulpgc.bigdata.searchengine.worker.roles.RoleRunner;
import es.ulpgc.bigdata.searchengine.worker.store.Document;
import es.ulpgc.bigdata.searchengine.worker.store.DocumentStore;
import es.ulpgc.bigdata.searchengine.worker.tasks.Task;
import es.ulpgc.bigdata.searchengine.worker.tasks.TaskStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Optional;

/**
 * Rol de ingesta (el "crawler"). Cada hilo:
 *   1. reserva una tarea INGEST de la cola compartida;
 *   2. descarga el libro (o lo lee de una carpeta local) y separa header y body;
 *   3. lo guarda en el datalake distribuido (y en el disco de este nodo);
 *   4. crea la tarea INDEX del libro: así un indexador solo recibe libros que ya están completos;
 *   5. marca la tarea INGEST como hecha.
 * Si el libro ya estaba guardado no se vuelve a descargar (idempotente).
 */
public final class IngestRunner extends RoleRunner {
    private static final Logger LOG = LoggerFactory.getLogger(IngestRunner.class);

    private final WorkerConfig wc;
    private final TaskStore tasks;
    private final DocumentStore documents;
    private final BookSource source;

    public IngestRunner(WorkerConfig wc, TaskStore tasks, DocumentStore documents) {
        super("ingest", wc.ingestThreads(), wc.pollMs());
        this.wc = wc;
        this.tasks = tasks;
        this.documents = documents;
        this.source = BookSource.fromSpec(wc.source(), wc.sourceDelayMs());
    }

    @Override
    protected boolean step() {
        Optional<Task> claimed = tasks.claim(Task.INGEST, wc.workerId(), wc.host(), wc.leaseMs());
        if (claimed.isEmpty()) return false;
        Task t = claimed.get();
        try {
            long units = 0;
            if (!documents.contains(t.bookId)) {
                byte[] raw = source.fetch(t.bookId);
                if (raw == null) {
                    tasks.release(t.id, wc.workerId(), "NOT_FOUND: el libro no existe en el origen", false, wc.maxAttempts());
                    return true;
                }
                Optional<Document> doc = DocumentStore.parse(t.bookId, raw, wc.workerId(), wc.host());
                if (doc.isEmpty()) {
                    tasks.release(t.id, wc.workerId(), "INVALID_BOOK_FORMAT: sin marcas START/END", false, wc.maxAttempts());
                    return true;
                }
                documents.put(doc.get(), raw);
                units = raw.length;
            }
            tasks.create(Task.INDEX, t.bookId);
            tasks.complete(t.id, wc.workerId(), wc.host(), units);
            done.incrementAndGet();
        } catch (IOException e) {
            errors.incrementAndGet();
            LOG.warn("Fallo descargando el libro {}: {}", t.bookId, e.toString());
            tasks.release(t.id, wc.workerId(), "DOWNLOAD_ERROR: " + e.getMessage(), true, wc.maxAttempts());
        }
        return true;
    }

    public String sourceDescription() {
        return source.describe();
    }
}
