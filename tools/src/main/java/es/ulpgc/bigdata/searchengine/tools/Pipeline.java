package es.ulpgc.bigdata.searchengine.tools;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Mide la ingesta y la indexación de un lote de libros.
 *
 *   --worker URL --ids 1-100 (o --from 1 --count 100) [--reset] --run-id R --out DIR [--timeout-s 1800]
 *
 * Crea las tareas de ingesta y espera hasta el punto de finalización explícito:
 *   ingesta terminada   = todas las tareas INGEST en DONE o FAILED
 *   indexación terminada = una tarea INDEX en DONE por cada libro ingerido (DONE = ya se puede buscar)
 * Escribe DIR/pipeline.csv (una fila por ejecución) y DIR/tasks_&lt;run&gt;.csv (cada tarea con el
 * worker y el host que la hizo, sus tiempos y si la retomó otro worker).
 */
final class Pipeline {
    private Pipeline() {}

    static int run(Args a) throws Exception {
        String worker = a.required("worker");
        List<Integer> ids = a.str("ids", null) != null ? a.ids("ids", "")
                : a.ids("x", a.integer("from", 1) + "-" + (a.integer("from", 1) + a.integer("count", 100) - 1));
        String runId = a.runId("pipeline");
        Path out = a.path("out", "results/" + runId);
        long timeoutMs = a.integer("timeout-s", 1800) * 1000L;
        String design = Http.getJson(worker + "/admin/cluster").getAsJsonObject().get("design").getAsString();
        int members = Http.getJson(worker + "/admin/cluster").getAsJsonObject().getAsJsonArray("members").size();
        if (a.flag("reset")) {
            Http.post(worker + "/admin/reset?confirm=yes", null);
            Http.sleep(3000);
        }

        long t0 = System.currentTimeMillis();
        // Las tareas se crean en trozos de 10 y en paralelo: cada alta es una operación remota con
        // copias de seguridad, y en una wifi lenta 100 altas seguidas tardan más de un minuto.
        java.util.concurrent.ExecutorService senders = java.util.concurrent.Executors.newFixedThreadPool(10);
        try {
            List<java.util.concurrent.Future<JsonElement>> sent = new ArrayList<>();
            for (int i = 0; i < ids.size(); i += 10) {
                String list = ids.subList(i, Math.min(ids.size(), i + 10)).stream()
                        .map(String::valueOf).collect(Collectors.joining(","));
                sent.add(senders.submit(() -> Http.post(worker + "/admin/ingest?ids=" + list, null)));
            }
            for (java.util.concurrent.Future<JsonElement> f : sent) {
                try {
                    f.get();
                } catch (java.util.concurrent.ExecutionException e) {
                    throw new java.io.IOException("No se pudieron crear las tareas de ingesta", e.getCause());
                }
            }
        } finally {
            senders.shutdownNow();
        }
        System.out.printf("[%s] %d libros en el diseño %s con %d miembros%n", runId, ids.size(), design, members);
        long tIngest = 0, tIndex = 0;
        int ingested = 0, failed = 0, indexed = 0;
        while (System.currentTimeMillis() - t0 < timeoutMs) {
            JsonObject counts = Http.getJson(worker + "/admin/tasks").getAsJsonObject().getAsJsonObject("counts");
            ingested = count(counts, "INGEST", "DONE");
            failed = count(counts, "INGEST", "FAILED");
            indexed = count(counts, "INDEX", "DONE");
            if (tIngest == 0 && ingested + failed >= ids.size()) tIngest = System.currentTimeMillis();
            if (tIngest != 0 && indexed >= ingested) {
                tIndex = System.currentTimeMillis();
                break;
            }
            Http.sleep(250);
        }
        if (tIndex == 0) System.out.println("AVISO: no se completó antes del timeout");

        JsonArray tasks = Http.getJson(worker + "/admin/tasks/list").getAsJsonArray();
        long firstCreated = Long.MAX_VALUE, lastIngest = 0, firstIndexCreated = Long.MAX_VALUE, lastIndex = 0, bytes = 0, postings = 0;
        int takeovers = 0;
        Map<String, Integer> byIngest = new TreeMap<>(), byIndex = new TreeMap<>();
        List<String> rows = new ArrayList<>();
        for (JsonElement e : tasks) {
            JsonObject t = e.getAsJsonObject();
            String type = t.get("type").getAsString(), state = t.get("state").getAsString();
            long created = t.get("createdAt").getAsLong(), doneAt = t.get("doneAt").getAsLong();
            String doneBy = str(t, "doneBy"), host = str(t, "doneHost");
            if (t.get("attempts").getAsInt() > 1) takeovers++;
            if ("DONE".equals(state)) {
                if ("INGEST".equals(type)) {
                    firstCreated = Math.min(firstCreated, created);
                    lastIngest = Math.max(lastIngest, doneAt);
                    bytes += t.get("units").getAsLong();
                    byIngest.merge(doneBy + "@" + host, 1, Integer::sum);
                } else {
                    firstIndexCreated = Math.min(firstIndexCreated, created);
                    lastIndex = Math.max(lastIndex, doneAt);
                    postings += t.get("units").getAsLong();
                    byIndex.merge(doneBy + "@" + host, 1, Integer::sum);
                }
            }
            rows.add(String.join(",", runId, design, t.get("id").getAsString(), type, Integer.toString(t.get("bookId").getAsInt()),
                    state, doneBy, host, Long.toString(created), Long.toString(t.get("claimedAt").getAsLong()), Long.toString(doneAt),
                    Integer.toString(t.get("attempts").getAsInt()), Long.toString(t.get("units").getAsLong()),
                    "\"" + str(t, "claimedBy") + "\"", "\"" + str(t, "lastError").replace("\"", "'") + "\""));
        }
        Http.appendCsv(out.resolve("tasks_" + runId + ".csv"),
                "run_id,design,task_id,type,book_id,state,done_by,done_host,created_at,claimed_at,done_at,attempts,units,claimed_by,last_error", rows);

        double ingestS = tIngest == 0 ? Double.NaN : (tIngest - t0) / 1000.0;
        double indexS = tIndex == 0 ? Double.NaN : (tIndex - t0) / 1000.0;
        double clusterIngestS = lastIngest == 0 ? Double.NaN : (lastIngest - firstCreated) / 1000.0;
        double clusterIndexS = lastIndex == 0 ? Double.NaN : (lastIndex - firstIndexCreated) / 1000.0;
        String row = String.join(",", runId, design, Integer.toString(members), Integer.toString(ids.size()),
                Integer.toString(ingested), Integer.toString(failed), Integer.toString(indexed),
                LoadGen.f(ingestS), LoadGen.f(ingested / ingestS), LoadGen.f(indexS), LoadGen.f(indexed / indexS),
                LoadGen.f(clusterIngestS), LoadGen.f(clusterIndexS), Long.toString(postings), LoadGen.f(postings / clusterIndexS),
                Long.toString(bytes), Integer.toString(takeovers),
                "\"" + byIngest + "\"", "\"" + byIndex + "\"");
        Http.appendCsv(out.resolve("pipeline.csv"),
                "run_id,design,members,books_requested,ingested,ingest_failed,indexed,ingest_s,ingest_docs_s,searchable_s,searchable_docs_s," +
                        "cluster_ingest_window_s,cluster_index_window_s,postings,postings_s,bytes_downloaded,tasks_retried,ingest_by_worker,index_by_worker",
                List.of(row));
        System.out.printf("  ingesta: %d libros (%d fallidos) en %.1f s = %.2f libros/s%n", ingested, failed, ingestS, ingested / ingestS);
        System.out.printf("  buscables: %d libros en %.1f s = %.2f libros/s; %d postings (%.0f postings/s)%n",
                indexed, indexS, indexed / indexS, postings, postings / clusterIndexS);
        System.out.printf("  por worker: ingesta %s, indexación %s, tareas repetidas %d%n", byIngest, byIndex, takeovers);
        return tIndex == 0 ? 1 : 0;
    }

    private static int count(JsonObject counts, String type, String state) {
        if (counts == null || !counts.has(type)) return 0;
        JsonObject t = counts.getAsJsonObject(type);
        return t.has(state) ? t.get(state).getAsInt() : 0;
    }

    private static String str(JsonObject o, String k) {
        return o.has(k) && !o.get(k).isJsonNull() ? o.get(k).getAsString() : "";
    }
}
