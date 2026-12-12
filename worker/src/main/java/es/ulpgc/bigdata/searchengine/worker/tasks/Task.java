package es.ulpgc.bigdata.searchengine.worker.tasks;

import java.io.Serializable;

/**
 * Una unidad de trabajo en el mapa "tasks": descargar un libro (INGEST) o indexarlo (INDEX).
 *
 * Ciclo de vida:
 *   PENDING  -> un worker la reserva (CLAIMED, con una reserva que caduca en LEASE_MS)
 *   CLAIMED  -> el mismo worker la termina (DONE) o la devuelve (PENDING otra vez, o FAILED
 *               si ya no tiene sentido reintentar)
 *   CLAIMED con la reserva caducada -> cualquier otro worker puede volver a reservarla: así se
 *               recupera el trabajo de un nodo caído.
 *
 * Los campos son públicos porque Hazelcast filtra y crea índices sobre ellos (type, state).
 */
public final class Task implements Serializable {
    public static final String INGEST = "INGEST";
    public static final String INDEX = "INDEX";
    public static final String PENDING = "PENDING";
    public static final String CLAIMED = "CLAIMED";
    public static final String DONE = "DONE";
    public static final String FAILED = "FAILED";

    public String id;
    public String type;
    public int bookId;
    public String state;
    public String owner;
    public String ownerHost;
    public long leaseUntil;
    public int attempts;
    public long createdAt;
    public long claimedAt;
    public long doneAt;
    public String doneBy;
    public String doneHost;
    public String lastError;
    /** Postings generados (INDEX) o bytes descargados (INGEST), para medir el rendimiento. */
    public long units;
    /** Historial corto de quién la reservó: "worker@host" separados por comas. */
    public String claimedBy = "";

    public static String id(String type, int bookId) {
        return type.toLowerCase() + "-" + bookId;
    }

    public static Task pending(String type, int bookId, long now) {
        Task t = new Task();
        t.id = id(type, bookId);
        t.type = type;
        t.bookId = bookId;
        t.state = PENDING;
        t.createdAt = now;
        return t;
    }

    public Task copy() {
        Task t = new Task();
        t.id = id; t.type = type; t.bookId = bookId; t.state = state; t.owner = owner;
        t.ownerHost = ownerHost; t.leaseUntil = leaseUntil; t.attempts = attempts;
        t.createdAt = createdAt; t.claimedAt = claimedAt; t.doneAt = doneAt; t.doneBy = doneBy;
        t.doneHost = doneHost; t.lastError = lastError; t.units = units; t.claimedBy = claimedBy;
        return t;
    }
}
