package es.ulpgc.bigdata.searchengine.worker.search;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Registro de las búsquedas atendidas por este worker, con el identificador de petición que
 * pone el gateway (X-Request-Id). Sirve para la matriz nodo x tarea: demuestra qué nodo
 * respondió qué petición.
 */
public final class SearchAudit {
    private static final int KEEP = 20;

    private final AtomicLong served = new AtomicLong();
    private final Deque<String> lastIds = new ArrayDeque<>();

    public void record(String requestId) {
        served.incrementAndGet();
        if (requestId == null || requestId.isBlank()) return;
        synchronized (lastIds) {
            lastIds.addFirst(System.currentTimeMillis() + " " + requestId);
            while (lastIds.size() > KEEP) lastIds.removeLast();
        }
    }

    public Stats snapshot(String workerId, String host) {
        synchronized (lastIds) {
            return new Stats(workerId, host, served.get(), new ArrayList<>(lastIds), System.currentTimeMillis());
        }
    }

    /** Lo que se publica en el mapa "search-audit". lastRequests: "epochMs requestId". */
    public record Stats(String workerId, String host, long served, List<String> lastRequests, long at) implements Serializable {}
}
