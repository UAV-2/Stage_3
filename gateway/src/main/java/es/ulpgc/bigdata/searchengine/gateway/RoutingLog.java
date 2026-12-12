package es.ulpgc.bigdata.searchengine.gateway;

import es.ulpgc.bigdata.searchengine.common.http.Json;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Historial de cambios del grupo de enrutado (una línea JSON por evento en
 * LOG_DIR/routing-&lt;gateway&gt;.jsonl): instancia nueva, lista, no lista, inalcanzable o
 * retirada. Con él se reconstruye la línea de tiempo de los experimentos de caídas.
 */
final class RoutingLog {
    private static final Logger LOG = LoggerFactory.getLogger(RoutingLog.class);
    private static final int KEEP = 500;

    private final Path file;
    private final Deque<Map<String, Object>> recent = new ArrayDeque<>();

    RoutingLog(Path dir, String gatewayId) {
        this.file = dir.resolve("routing-" + gatewayId + ".jsonl");
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            LOG.warn("No se pudo crear {}: {}", dir, e.toString());
        }
    }

    synchronized void event(String event, Backend b, int poolSize) {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("ts", System.currentTimeMillis());
        e.put("event", event);
        e.put("worker_id", b.workerId);
        e.put("host", b.host);
        e.put("url", b.url);
        e.put("state", b.state.toString());
        e.put("reason", b.reason);
        e.put("index_version", b.indexVersion);
        e.put("pool_size", poolSize);
        recent.addLast(e);
        while (recent.size() > KEEP) recent.removeFirst();
        LOG.info("routing {} {} ({}) -> grupo de {} instancias", event, b.workerId, b.reason, poolSize);
        try {
            Files.writeString(file, Json.GSON.toJson(e) + "\n", StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException ex) {
            LOG.warn("No se pudo escribir {}: {}", file, ex.toString());
        }
    }

    synchronized List<Map<String, Object>> since(long ts) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> e : recent) if ((Long) e.get("ts") >= ts) out.add(e);
        return out;
    }
}
