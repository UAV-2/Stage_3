package es.ulpgc.bigdata.searchengine.gateway;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.ClientConnectionStrategyConfig;
import com.hazelcast.core.HazelcastInstance;
import es.ulpgc.bigdata.searchengine.common.Config;
import es.ulpgc.bigdata.searchengine.common.http.ServiceServer;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Gateway: la única entrada pública del buscador.
 *
 *   API pública:   GET /api/search, GET /api/books/{id}, GET /api/search/filters
 *   Operación:     GET /gateway/pool (instancias conocidas y su estado),
 *                  GET /gateway/routing?since=epochMs (cambios del grupo), GET /status
 *
 * Es infraestructura de apoyo, no un worker: no guarda datos ni ejecuta tareas. Se conecta al
 * clúster como cliente de Hazelcast solo para leer el registro de workers.
 *
 * Variables: PORT (8080), DESIGN / CLUSTER_NAME, HZ_MEMBERS, GATEWAY_ID, DISCOVERY_MS (1000),
 * HEALTH_TIMEOUT_MS (800), PROXY_TIMEOUT_MS (3000), RETRIES (1), LOG_DIR (logs),
 * HTTP_THREADS (64).
 */
public final class GatewayApp {
    private GatewayApp() {}

    public static void main(String[] args) throws Exception {
        String design = Config.str("DESIGN", "A").toUpperCase(Locale.ROOT);
        String clusterName = Config.str("CLUSTER_NAME", "stage3-" + design.toLowerCase(Locale.ROOT));
        int port = Config.integer("PORT", 8080);
        String gatewayId = Config.str("GATEWAY_ID", "gw-" + InetAddress.getLocalHost().getHostName() + "-" + port);
        if (System.getProperty("REPLICA_ID") == null) System.setProperty("REPLICA_ID", gatewayId);
        if (Config.str("HTTP_THREADS", null) == null) System.setProperty("HTTP_THREADS", "64");

        ClientConfig cc = new ClientConfig();
        cc.setClusterName(clusterName);
        cc.setInstanceName(gatewayId);
        cc.setProperty("hazelcast.logging.type", "slf4j");
        cc.setProperty("hazelcast.phone.home.enabled", "false");
        List<String> members = new ArrayList<>(Config.list("HZ_MEMBERS", "127.0.0.1"));
        cc.getNetworkConfig().setAddresses(members).setSmartRouting(true);
        // Arranca aunque el clúster aún no exista y se reconecta solo si lo pierde.
        cc.getConnectionStrategyConfig().setAsyncStart(true)
                .setReconnectMode(ClientConnectionStrategyConfig.ReconnectMode.ASYNC)
                .getConnectionRetryConfig().setClusterConnectTimeoutMillis(Long.MAX_VALUE).setMaxBackoffMillis(2000);
        HazelcastInstance client = HazelcastClient.newHazelcastClient(cc);

        RoutingLog log = new RoutingLog(Config.path("LOG_DIR", "logs"), gatewayId);
        Discovery discovery = new Discovery(client, Config.integer("DISCOVERY_MS", 1000),
                Config.integer("HEALTH_TIMEOUT_MS", 800), log);
        Proxy proxy = new Proxy(discovery, Config.integer("PROXY_TIMEOUT_MS", 3000), Config.integer("RETRIES", 1), gatewayId);

        ServiceServer server = new ServiceServer("gateway", port);
        server.start(app -> {
            app.get("/api/search", ctx -> proxy.forward(ctx, "/search"));
            app.get("/api/books/{book_id}", ctx -> proxy.forward(ctx, "/books/" + ctx.pathParam("book_id")));
            app.get("/api/search/filters", ctx -> proxy.forward(ctx, "/search/filters"));
            app.get("/gateway/pool", ctx -> ctx.json(pool(discovery, design, clusterName)));
            app.get("/gateway/routing", ctx -> ctx.json(log.since(
                    Long.parseLong(ctx.queryParamMap().getOrDefault("since", List.of("0")).get(0)))));
        }, () -> {
            Map<String, Object> s = new LinkedHashMap<>();
            s.put("design", design);
            s.put("cluster_name", clusterName);
            s.put("ready_backends", discovery.pool().size());
            s.put("requests_served", proxy.served.get());
            s.put("requests_failed", proxy.failed.get());
            s.put("retries", proxy.retried.get());
            s.put("registry_reachable", discovery.registryReachable());
            return s;
        });
        discovery.start();
    }

    private static Map<String, Object> pool(Discovery d, String design, String clusterName) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("design", design);
        out.put("cluster_name", clusterName);
        out.put("at", System.currentTimeMillis());
        out.put("registry_reachable", d.registryReachable());
        out.put("last_registry_read_at", d.lastRegistryReadAt());
        out.put("routing_pool", d.pool().stream().map(b -> b.workerId).toList());
        List<Map<String, Object>> all = new ArrayList<>();
        for (Backend b : d.known()) all.add(b.describe());
        all.sort((a, b) -> ((String) a.get("worker_id")).compareTo((String) b.get("worker_id")));
        out.put("instances", all);
        return out;
    }
}
