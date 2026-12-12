package es.ulpgc.bigdata.searchengine.tools;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;

/**
 * Frescura del índice: tiempo desde que una actualización se completa hasta que cada instancia
 * de búsqueda lista devuelve el resultado correcto.
 *
 *   --gateway URL --worker URL --repeat 5 --run-id R --out DIR [--base-id 900000]
 *
 * Cada repetición sube un libro sonda con una palabra única (POST /admin/documents), espera a
 * que su tarea INDEX esté DONE (= publicada) y consulta esa palabra en cada instancia lista
 * hasta que aparece. Escribe DIR/freshness.csv con una fila por instancia y sonda.
 * Las sondas usan ids desde 900000 para no mezclarse con el corpus: hay que medir la frescura
 * DESPUÉS de verify, o descontarlas.
 */
final class Freshness {
    private Freshness() {}

    static int run(Args a) throws Exception {
        String gateway = a.str("gateway", "http://127.0.0.1:8080");
        String worker = a.required("worker");
        int repeat = a.integer("repeat", 5);
        String runId = a.runId("freshness");
        Path out = a.path("out", "results/" + runId);
        Random rnd = new Random();
        int baseId = a.integer("base-id", 900_000 + rnd.nextInt(9) * 10_000);
        List<String> rows = new ArrayList<>();
        for (int i = 1; i <= repeat; i++) {
            String token = "zqfresh" + letters(rnd, 8);
            int bookId = baseId + i;
            long tUpload = System.currentTimeMillis();
            Http.post(worker + "/admin/documents?book_id=" + bookId, probe(token, bookId).getBytes(StandardCharsets.UTF_8));
            long tDone = 0, clusterDone = 0;
            while (System.currentTimeMillis() - tUpload < 120_000) {
                JsonObject t = Http.getJson(worker + "/admin/tasks/index-" + bookId).getAsJsonObject();
                if ("DONE".equals(t.get("state").getAsString())) {
                    tDone = System.currentTimeMillis();
                    clusterDone = t.get("doneAt").getAsLong();
                    break;
                }
                Http.sleep(20);
            }
            List<String[]> backends = new ArrayList<>();
            for (JsonElement e : Http.getJson(gateway + "/gateway/pool").getAsJsonObject().getAsJsonArray("instances")) {
                JsonObject b = e.getAsJsonObject();
                if ("READY".equals(b.get("state").getAsString()))
                    backends.add(new String[]{b.get("worker_id").getAsString(), b.get("url").getAsString()});
            }
            Map<String, Long> visible = new ConcurrentHashMap<>();
            CountDownLatch latch = new CountDownLatch(backends.size());
            for (String[] b : backends) {
                Thread th = new Thread(() -> {
                    long deadline = System.currentTimeMillis() + 60_000;
                    while (System.currentTimeMillis() < deadline) {
                        try {
                            HttpResponse<String> r = Http.get(b[1] + "/search?q=" + token, 5000);
                            if (r.statusCode() == 200 && JsonParser.parseString(r.body()).getAsJsonObject().get("total").getAsInt() >= 1) {
                                visible.put(b[0], System.currentTimeMillis());
                                break;
                            }
                        } catch (Exception ignored) {
                            // la instancia puede estar ocupada o reiniciándose
                        }
                        Http.sleep(10);
                    }
                    latch.countDown();
                });
                th.setDaemon(true);
                th.start();
            }
            latch.await();
            List<Long> fresh = new ArrayList<>();
            for (String[] b : backends) {
                Long v = visible.get(b[0]);
                long freshness = v == null || tDone == 0 ? -1 : Math.max(0, v - tDone);
                if (freshness >= 0) fresh.add(freshness);
                rows.add(String.join(",", runId, Integer.toString(i), Integer.toString(bookId), token, Long.toString(tUpload),
                        Long.toString(tDone), Long.toString(clusterDone), b[0], v == null ? "" : Long.toString(v),
                        v == null ? "" : Long.toString(freshness), v == null ? "" : Long.toString(v - tUpload)));
            }
            Collections.sort(fresh);
            System.out.printf("  sonda %d: indexada %d ms tras subirla; visible en %d/%d instancias, la última a %s ms%n",
                    i, tDone - tUpload, fresh.size(), backends.size(), fresh.isEmpty() ? "-" : fresh.get(fresh.size() - 1));
        }
        Http.appendCsv(out.resolve("freshness.csv"),
                "run_id,probe,book_id,token,uploaded_at,index_done_seen_at,index_done_cluster_at,backend,visible_at,freshness_ms,upload_to_visible_ms",
                rows);
        System.out.println("Resultados en " + out.resolve("freshness.csv").toAbsolutePath());
        return 0;
    }

    private static String letters(Random rnd, int n) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < n; i++) sb.append((char) ('a' + rnd.nextInt(26)));
        return sb.toString();
    }

    /** Libro mínimo con formato de Gutenberg que contiene una palabra única. */
    static String probe(String token, int bookId) {
        return "The Project Gutenberg eBook of Freshness probe " + token + "\n\n"
                + "Title: Freshness probe " + token + "\n"
                + "Author: Stage 3 probe\n"
                + "Release date: January 1, 2000 [eBook #" + bookId + "]\n"
                + "Language: English\n\n"
                + "*** START OF THE PROJECT GUTENBERG EBOOK FRESHNESS PROBE ***\n"
                + token + " is the only word that matters in this probe. " + token + " " + token + "\n"
                + "*** END OF THE PROJECT GUTENBERG EBOOK FRESHNESS PROBE ***\n";
    }
}
