package es.ulpgc.bigdata.searchengine.gateway;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/** Una instancia de búsqueda conocida por el gateway y su último estado de salud. */
final class Backend {
    enum State { READY, NOT_READY, UNREACHABLE }

    final String workerId;
    volatile String url;
    volatile String host;
    volatile State state = State.NOT_READY;
    volatile String reason = "NOT_CHECKED";
    volatile long indexVersion = -1;
    volatile long lastCheckAt;
    volatile long lastCheckMs;
    volatile long since = System.currentTimeMillis();
    final AtomicLong requests = new AtomicLong();
    final AtomicLong failures = new AtomicLong();

    Backend(String workerId, String url, String host) {
        this.workerId = workerId;
        this.url = url;
        this.host = host;
    }

    Map<String, Object> describe() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("worker_id", workerId);
        m.put("host", host);
        m.put("url", url);
        m.put("state", state.toString());
        m.put("reason", reason);
        m.put("index_version", indexVersion);
        m.put("state_since", since);
        m.put("last_check_at", lastCheckAt);
        m.put("last_check_ms", lastCheckMs);
        m.put("requests", requests.get());
        m.put("failures", failures.get());
        return m;
    }
}
