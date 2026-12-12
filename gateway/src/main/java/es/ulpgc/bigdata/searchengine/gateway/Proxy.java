package es.ulpgc.bigdata.searchengine.gateway;

import es.ulpgc.bigdata.searchengine.common.http.ServiceServer;
import io.javalin.http.Context;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Reenvía las peticiones públicas a una instancia de búsqueda lista (round-robin).
 *
 * Traducción de rutas: /api/search -> /search, /api/books/{id} -> /books/{id},
 * /api/search/filters -> /search/filters (la query string pasa tal cual).
 *
 * Si la instancia elegida falla (no responde, timeout o 5xx), se saca del grupo y la petición
 * se repite en la siguiente, hasta RETRIES veces más: las búsquedas son de solo lectura, así
 * que repetirlas es seguro. Cada respuesta lleva X-Request-Id, X-Backend y X-Attempts para
 * poder seguir cada petición hasta el nodo que la respondió.
 */
final class Proxy {
    private final Discovery discovery;
    private final Duration timeout;
    private final int retries;
    private final String gatewayId;
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(1)).build();
    private final AtomicLong next = new AtomicLong();
    private final AtomicLong seq = new AtomicLong();
    final AtomicLong served = new AtomicLong();
    final AtomicLong failed = new AtomicLong();
    final AtomicLong retried = new AtomicLong();

    Proxy(Discovery discovery, long timeoutMs, int retries, String gatewayId) {
        this.discovery = discovery;
        this.timeout = Duration.ofMillis(timeoutMs);
        this.retries = retries;
        this.gatewayId = gatewayId;
    }

    void forward(Context ctx, String internalPath) {
        String requestId = ctx.header("X-Request-Id");
        if (requestId == null || requestId.isBlank()) requestId = gatewayId + "-" + seq.incrementAndGet();
        ctx.header("X-Request-Id", requestId);
        String query = ctx.queryString();
        String last = "NO_BACKEND_READY";
        for (int attempt = 1; attempt <= retries + 1; attempt++) {
            List<Backend> pool = discovery.pool();
            if (pool.isEmpty()) break;
            Backend b = pool.get((int) Math.floorMod(next.getAndIncrement(), (long) pool.size()));
            String url = b.url + internalPath + (query == null || query.isEmpty() ? "" : "?" + query);
            try {
                HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(timeout)
                        .header("X-Request-Id", requestId).GET().build(), HttpResponse.BodyHandlers.ofString());
                b.requests.incrementAndGet();
                if (r.statusCode() >= 500) {
                    b.failures.incrementAndGet();
                    discovery.markFailed(b, "HTTP_" + r.statusCode());
                    last = b.workerId + " HTTP " + r.statusCode();
                    retried.incrementAndGet();
                    continue;
                }
                ctx.header("X-Backend", b.workerId);
                ctx.header("X-Attempts", Integer.toString(attempt));
                ctx.status(r.statusCode()).contentType("application/json").result(r.body());
                served.incrementAndGet();
                return;
            } catch (IOException e) {
                b.failures.incrementAndGet();
                discovery.markFailed(b, e.getClass().getSimpleName());
                last = b.workerId + " " + e.getClass().getSimpleName();
                retried.incrementAndGet();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        failed.incrementAndGet();
        ServiceServer.error(ctx, 503, "NO_BACKEND_AVAILABLE", "Ninguna instancia de búsqueda lista pudo responder (" + last + ")");
    }
}
