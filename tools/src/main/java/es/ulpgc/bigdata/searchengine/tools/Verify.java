package es.ulpgc.bigdata.searchengine.tools;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.net.http.HttpResponse;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * Comprueba la integridad de los datos y la equivalencia de las respuestas.
 *
 *   --gateway URL --worker URL --expected expected.json [--corpus DIR] --run-id R --out DIR
 *
 * 1. Consultas: cada consulta de expected.json a través del gateway y directamente a cada
 *    instancia lista; total y primera página (book_id y score) deben coincidir.
 * 2. Libros: sha256 de cada libro del clúster frente al fichero del corpus (falta, distinto, sobra).
 * 3. Índice: libros publicados frente a los esperados (falta o sobra).
 * 4. Tareas: recuento por estado, tareas fallidas y tareas que se repitieron (otro worker
 *    terminó el trabajo de uno caído).
 * Escribe DIR/verify_&lt;run&gt;.json y devuelve 1 si algo no cuadra.
 */
final class Verify {
    private Verify() {}

    static int run(Args a) throws Exception {
        String gateway = a.str("gateway", "http://127.0.0.1:8080");
        String worker = a.required("worker");
        String runId = a.runId("verify");
        Path out = a.path("out", "results/" + runId);
        JsonObject expected = JsonParser.parseString(Files.readString(a.path("expected", "results/expected.json"),
                StandardCharsets.UTF_8)).getAsJsonObject();
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("run_id", runId);
        report.put("at", System.currentTimeMillis());
        int problems = 0;

        // 1. respuestas
        List<String> targets = new ArrayList<>();
        targets.add(gateway + "/api");
        JsonObject pool = Http.getJson(gateway + "/gateway/pool").getAsJsonObject();
        for (JsonElement e : pool.getAsJsonArray("instances")) {
            JsonObject b = e.getAsJsonObject();
            if ("READY".equals(b.get("state").getAsString())) targets.add(b.get("url").getAsString());
        }
        List<Map<String, Object>> mismatches = new ArrayList<>();
        int checks = 0;
        for (JsonElement q : expected.getAsJsonArray("queries")) {
            JsonObject exp = q.getAsJsonObject();
            String qs = exp.get("query").getAsString();
            for (String t : targets) {
                checks++;
                HttpResponse<String> r = Http.get(t + "/search?" + qs, 10_000);
                Optional<String> diff = r.statusCode() != 200 ? Optional.of("HTTP " + r.statusCode())
                        : compare(exp, JsonParser.parseString(r.body()).getAsJsonObject());
                if (diff.isPresent()) {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("query", qs);
                    m.put("target", t);
                    m.put("problem", diff.get());
                    mismatches.add(m);
                }
            }
        }
        problems += mismatches.size();
        report.put("query_checks", checks);
        report.put("query_targets", targets);
        report.put("query_mismatches", mismatches);

        // 2. libros
        Set<Integer> expectedIds = new TreeSet<>();
        for (JsonElement e : expected.getAsJsonArray("book_ids")) expectedIds.add(e.getAsInt());
        JsonObject sums = Http.getJson(worker + "/admin/documents/checksums").getAsJsonObject();
        List<Integer> missingDocs = new ArrayList<>(), badDocs = new ArrayList<>(), extraDocs = new ArrayList<>();
        Path corpus = a.str("corpus", null) == null ? null : a.path("corpus", null);
        for (int id : expectedIds) {
            JsonElement s = sums.get(Integer.toString(id));
            if (s == null) {
                missingDocs.add(id);
                continue;
            }
            if (corpus != null) {
                Optional<byte[]> raw = MemoryIndex.read(corpus, id);
                if (raw.isPresent() && !sha256(raw.get()).equals(s.getAsString())) badDocs.add(id);
            }
        }
        for (String k : sums.keySet()) if (!expectedIds.contains(Integer.parseInt(k))) extraDocs.add(Integer.parseInt(k));
        problems += missingDocs.size() + badDocs.size();
        report.put("documents_in_cluster", sums.size());
        report.put("documents_missing", missingDocs);
        report.put("documents_checksum_mismatch", badDocs);
        report.put("documents_not_expected", extraDocs);

        // 3. índice publicado
        JsonObject index = Http.getJson(worker + "/admin/index?books=true").getAsJsonObject();
        Set<Integer> published = new TreeSet<>();
        for (String k : index.getAsJsonObject("books").keySet()) published.add(Integer.parseInt(k));
        List<Integer> notPublished = new ArrayList<>(), extraPublished = new ArrayList<>();
        for (int id : expectedIds) if (!published.contains(id)) notPublished.add(id);
        for (int id : published) if (!expectedIds.contains(id)) extraPublished.add(id);
        problems += notPublished.size();
        report.put("index_version", index.get("version").getAsLong());
        report.put("books_published", published.size());
        report.put("books_not_published", notPublished);
        report.put("books_published_not_expected", extraPublished);

        // 4. tareas
        report.put("tasks", Http.getJson(worker + "/admin/tasks").getAsJsonObject().get("counts"));
        JsonArray failed = Http.getJson(worker + "/admin/tasks/list?state=FAILED").getAsJsonArray();
        List<String> failedTasks = new ArrayList<>();
        for (JsonElement e : failed) {
            JsonObject t = e.getAsJsonObject();
            failedTasks.add(t.get("id").getAsString() + " (" + (t.get("lastError").isJsonNull() ? "" : t.get("lastError").getAsString()) + ")");
        }
        report.put("tasks_failed", failedTasks);
        JsonArray all = Http.getJson(worker + "/admin/tasks/list").getAsJsonArray();
        List<String> retried = new ArrayList<>();
        for (JsonElement e : all) {
            JsonObject t = e.getAsJsonObject();
            if (t.get("attempts").getAsInt() > 1) retried.add(t.get("id").getAsString() + " <- " + t.get("claimedBy").getAsString());
        }
        report.put("tasks_retried_or_taken_over", retried);
        report.put("problems", problems);
        report.put("ok", problems == 0);

        Http.writeJson(out.resolve("verify_" + runId + ".json"), report);
        System.out.printf("Verificación %s: %d comprobaciones de consultas (%d distintas), %d libros (%d faltan, %d con sha256 distinto), " +
                        "%d publicados (%d sin publicar), %d tareas repetidas -> %s%n",
                runId, checks, mismatches.size(), sums.size(), missingDocs.size(), badDocs.size(), published.size(),
                notPublished.size(), retried.size(), problems == 0 ? "OK" : "HAY PROBLEMAS");
        return problems == 0 ? 0 : 1;
    }

    /** El mismo sha256 que calcula el worker al guardar el libro (sobre el fichero original). */
    static String sha256(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    /** Diferencia entre la respuesta esperada y la obtenida, o vacío si coinciden. */
    static Optional<String> compare(JsonObject exp, JsonObject got) {
        int et = exp.get("total").getAsInt(), gt = got.get("total").getAsInt();
        if (et != gt) return Optional.of("total esperado " + et + ", obtenido " + gt);
        JsonArray er = exp.getAsJsonArray("results"), gr = got.getAsJsonArray("results");
        if (er.size() != gr.size()) return Optional.of("página de " + er.size() + " esperada, " + gr.size() + " obtenida");
        for (int i = 0; i < er.size(); i++) {
            JsonObject e = er.get(i).getAsJsonObject(), g = gr.get(i).getAsJsonObject();
            if (e.get("book_id").getAsInt() != g.get("book_id").getAsInt())
                return Optional.of("posición " + (i + 1) + ": libro " + e.get("book_id") + " esperado, " + g.get("book_id") + " obtenido");
            if (Math.abs(e.get("score").getAsDouble() - g.get("score").getAsDouble()) > 1e-3)
                return Optional.of("posición " + (i + 1) + ": score " + e.get("score") + " esperado, " + g.get("score") + " obtenido");
        }
        return Optional.empty();
    }
}
