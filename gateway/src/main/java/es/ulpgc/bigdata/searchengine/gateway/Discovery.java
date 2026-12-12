package es.ulpgc.bigdata.searchengine.gateway;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import es.ulpgc.bigdata.searchengine.common.cluster.WorkerInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Descubrimiento y comprobación de salud de las instancias de búsqueda.
 *
 * Cada DISCOVERY_MS:
 *   1. lee el registro de workers del clúster (mapa "workers", con caducidad de 10 s): las
 *      instancias nuevas o sustituidas aparecen solas y las que mueren desaparecen;
 *   2. comprueba GET /ready en cada worker con el rol search: solo entran en el grupo de
 *      enrutado las que responden 200, es decir, las que pueden servir la versión publicada;
 *   3. registra cada cambio de estado en el RoutingLog.
 * Si el gateway pierde el contacto con el clúster, sigue comprobando las instancias que ya
 * conocía, así que puede seguir enrutando.
 */
final class Discovery {
    private static final Logger LOG = LoggerFactory.getLogger(Discovery.class);

    private final HazelcastInstance client;
    private final long periodMs;
    private final Duration checkTimeout;
    private final RoutingLog log;
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(1)).build();
    private final Map<String, Backend> known = new ConcurrentHashMap<>();
    private final AtomicReference<List<Backend>> pool = new AtomicReference<>(List.of());
    private final ExecutorService checkers = Executors.newFixedThreadPool(8, r -> {
        Thread t = new Thread(r, "health-check");
        t.setDaemon(true);
        return t;
    });
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "discovery");
        t.setDaemon(true);
        return t;
    });
    private volatile boolean registryReachable;
    private volatile long lastRegistryReadAt;

    Discovery(HazelcastInstance client, long periodMs, long checkTimeoutMs, RoutingLog log) {
        this.client = client;
        this.periodMs = periodMs;
        this.checkTimeout = Duration.ofMillis(checkTimeoutMs);
        this.log = log;
    }

    void start() {
        timer.scheduleWithFixedDelay(this::round, 0, periodMs, TimeUnit.MILLISECONDS);
    }

    List<Backend> pool() {
        return pool.get();
    }

    Collection<Backend> known() {
        return known.values();
    }

    boolean registryReachable() {
        return registryReachable;
    }

    long lastRegistryReadAt() {
        return lastRegistryReadAt;
    }

    /** Un fallo al reenviar una petición saca la instancia del grupo hasta la siguiente comprobación. */
    synchronized void markFailed(Backend b, String reason) {
        if (b.state == Backend.State.READY) {
            change(b, Backend.State.UNREACHABLE, reason);
            rebuildPool();
            log.event("REMOVED_AFTER_ERROR", b, pool.get().size());
        }
    }

    private void round() {
        try {
            readRegistry();
            List<Future<?>> checks = new ArrayList<>();
            for (Backend b : known.values()) checks.add(checkers.submit(() -> check(b)));
            for (Future<?> f : checks) {
                try {
                    f.get();
                } catch (Exception ignored) {
                    // la propia comprobación registra el error
                }
            }
            rebuildPool();
        } catch (RuntimeException e) {
            LOG.warn("Ronda de descubrimiento fallida: {}", e.toString());
        }
    }

    private void readRegistry() {
        Map<String, Object[]> found = new HashMap<>();
        try {
            IMap<String, WorkerInfo> workers = client.getMap("workers");
            for (WorkerInfo w : workers.values()) {
                if (!w.hasRole("search")) continue;
                found.put(w.workerId, new Object[]{w.url, w.host});
            }
            registryReachable = true;
            lastRegistryReadAt = System.currentTimeMillis();
        } catch (RuntimeException e) {
            if (registryReachable) LOG.warn("No se puede leer el registro del clúster: {}", e.toString());
            registryReachable = false;
            return; // se siguen comprobando las instancias conocidas
        }
        for (Map.Entry<String, Object[]> e : found.entrySet()) {
            Backend b = known.get(e.getKey());
            String url = (String) e.getValue()[0];
            if (b == null) {
                b = new Backend(e.getKey(), url, (String) e.getValue()[1]);
                known.put(b.workerId, b);
                log.event("DISCOVERED", b, pool.get().size());
            } else if (!url.equals(b.url)) {
                b.url = url;
                log.event("URL_CHANGED", b, pool.get().size());
            }
        }
        for (Backend b : List.copyOf(known.values())) {
            if (!found.containsKey(b.workerId)) {
                known.remove(b.workerId);
                b.reason = "LEFT_REGISTRY";
                rebuildPool();
                log.event("LEFT", b, pool.get().size());
            }
        }
    }

    private void check(Backend b) {
        long t0 = System.nanoTime();
        Backend.State state;
        String reason;
        long version = b.indexVersion;
        try {
            HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(b.url + "/ready"))
                    .timeout(checkTimeout).GET().build(), HttpResponse.BodyHandlers.ofString());
            JsonObject body = parse(r.body());
            reason = body != null && body.has("reason") ? body.get("reason").getAsString() : "HTTP_" + r.statusCode();
            if (body != null && body.has("local_version")) version = body.get("local_version").getAsLong();
            state = r.statusCode() == 200 ? Backend.State.READY : Backend.State.NOT_READY;
        } catch (Exception e) {
            state = Backend.State.UNREACHABLE;
            reason = e.getClass().getSimpleName();
        }
        b.lastCheckAt = System.currentTimeMillis();
        b.lastCheckMs = (System.nanoTime() - t0) / 1_000_000;
        b.indexVersion = version;
        if (state != b.state) {
            change(b, state, reason);
            rebuildPool();
            log.event(state.toString(), b, pool.get().size());
        } else {
            b.reason = reason;
        }
    }

    private static void change(Backend b, Backend.State state, String reason) {
        b.state = state;
        b.reason = reason;
        b.since = System.currentTimeMillis();
    }

    private void rebuildPool() {
        List<Backend> ready = new ArrayList<>();
        for (Backend b : known.values()) if (b.state == Backend.State.READY) ready.add(b);
        ready.sort((a, c) -> a.workerId.compareTo(c.workerId));
        pool.set(List.copyOf(ready));
    }

    private static JsonObject parse(String s) {
        try {
            JsonElement e = JsonParser.parseString(s);
            return e.isJsonObject() ? e.getAsJsonObject() : null;
        } catch (RuntimeException e) {
            return null;
        }
    }
}
