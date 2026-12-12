package es.ulpgc.bigdata.searchengine.tools;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Foto del clúster para el informe: miembros, hosts, workers con sus roles e hilos, datos
 * propios y copias de cada nodo, matriz nodo x tarea y estado del gateway.
 *
 *   --gateway URL --worker URL --out DIR/cluster_&lt;run&gt;.json
 */
final class ClusterSnapshot {
    private ClusterSnapshot() {}

    static int run(Args a) throws Exception {
        String gateway = a.str("gateway", "http://127.0.0.1:8080");
        String worker = a.required("worker");
        Path out = a.path("out", "results/cluster_" + System.currentTimeMillis() + ".json");
        Map<String, Object> snap = new LinkedHashMap<>();
        snap.put("at", System.currentTimeMillis());
        snap.put("cluster", Http.getJson(worker + "/admin/cluster"));
        snap.put("assignments", Http.getJson(worker + "/admin/roles"));
        snap.put("matrix", Http.getJson(worker + "/admin/matrix"));
        snap.put("tasks", Http.getJson(worker + "/admin/tasks"));
        Map<String, Object> workers = new LinkedHashMap<>();
        for (JsonElement e : Http.getJson(worker + "/admin/workers").getAsJsonArray()) {
            JsonObject w = e.getAsJsonObject();
            String id = w.get("workerId").getAsString();
            try {
                workers.put(id, Http.getJson(w.get("url").getAsString() + "/status"));
            } catch (Exception ex) {
                workers.put(id, Map.of("error", ex.toString(), "registry", w));
            }
        }
        snap.put("workers", workers);
        try {
            snap.put("gateway_pool", Http.getJson(gateway + "/gateway/pool"));
            snap.put("gateway_status", Http.getJson(gateway + "/status"));
        } catch (Exception ex) {
            snap.put("gateway_error", ex.toString());
        }
        Http.writeJson(out, snap);
        System.out.println("Foto del clúster en " + out.toAbsolutePath());
        return 0;
    }
}
