package es.ulpgc.bigdata.searchengine.tools;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;

/**
 * Carga de búsquedas contra el gateway con N clientes en bucle cerrado (cada cliente lanza la
 * siguiente consulta en cuanto recibe la respuesta). Está en Java para que el generador no sea
 * el cuello de botella, como pasó en el Stage 2 con Python.
 *
 * Opciones: --gateway URL --concurrency 1,4,16 --duration 30 --warmup 5 --timeout-ms 5000
 *           --queries fichero (una query string por línea, por ejemplo "q=whale&language=en")
 *           --run-id R --out DIR --raw (guarda también cada petición)
 *
 * Escribe en DIR:
 *   search_summary.csv   una fila por nivel de concurrencia: throughput, media, p50/p95/p99, máximo, errores
 *   search_timeline.csv  una fila por segundo: correctas, errores, p95 e instancias que respondieron
 *   search_requests.csv  (con --raw) cada petición con su X-Request-Id y X-Backend
 *
 * Cada cliente guarda sus medidas en arrays de tipos primitivos (sin un objeto por petición),
 * para que el recolector de basura del propio generador no añada pausas a las latencias.
 */
final class LoadGen {
    static final List<String> DEFAULT_QUERIES = List.of("q=adventure", "q=island", "q=love", "q=war+peace",
            "q=ship+captain+sea", "q=whale", "q=king+queen", "q=murder+detective", "q=love&language=en",
            "q=sea&author=melville", "q=war&offset=20&limit=20", "q=garden", "q=river+boat", "q=night+dark");
    private static final short TIMEOUT = -1, CONN_ERROR = 0;

    /** Medidas de un cliente: la petición n-ésima está en la posición n-1 de cada array. */
    private static final class Recorder {
        long[] start = new long[1 << 14];
        float[] latency = new float[1 << 14];
        short[] status = new short[1 << 14];
        byte[] backend = new byte[1 << 14];
        byte[] attempts = new byte[1 << 14];
        int n;

        void add(long t0, float lat, short st, byte be, byte att) {
            if (n == start.length) {
                int len = n * 2;
                start = Arrays.copyOf(start, len);
                latency = Arrays.copyOf(latency, len);
                status = Arrays.copyOf(status, len);
                backend = Arrays.copyOf(backend, len);
                attempts = Arrays.copyOf(attempts, len);
            }
            start[n] = t0;
            latency[n] = lat;
            status[n] = st;
            backend[n] = be;
            attempts[n] = att;
            n++;
        }
    }

    /** Nombres de instancia -> número pequeño (las medidas guardan solo el número). */
    private static final Map<String, Byte> BACKEND_IDS = new ConcurrentHashMap<>();
    private static final List<String> BACKEND_NAMES = new ArrayList<>(List.of(""));

    private LoadGen() {}

    static int run(Args a) throws Exception {
        String gateway = a.str("gateway", "http://127.0.0.1:8080");
        List<String> queries = queries(a);
        int duration = a.integer("duration", 30), warmup = a.integer("warmup", 5);
        long timeoutMs = a.integer("timeout-ms", 5000);
        String runId = a.runId("load");
        Path out = a.path("out", "results/" + runId);
        boolean raw = a.flag("raw");
        for (int c : a.ints("concurrency", "1,4,16")) {
            System.out.printf("[%s] concurrencia %d: %d s de calentamiento + %d s de medida%n", runId, c, warmup, duration);
            if (warmup > 0) runLevel(gateway, queries, c, warmup, timeoutMs, runId + "-warmup");
            Recorder[] rec = runLevel(gateway, queries, c, duration, timeoutMs, runId);
            write(out, runId, c, duration, rec, raw);
        }
        System.out.println("Resultados en " + out.toAbsolutePath());
        return 0;
    }

    static List<String> queries(Args a) throws IOException {
        String file = a.str("queries", null);
        if (file == null) return DEFAULT_QUERIES;
        List<String> out = new ArrayList<>();
        for (String line : Files.readAllLines(Path.of(file), StandardCharsets.UTF_8)) {
            if (!line.isBlank() && !line.startsWith("#")) out.add(line.strip());
        }
        return out;
    }

    private static byte backendId(String name) {
        if (name == null || name.isEmpty()) return 0;
        return BACKEND_IDS.computeIfAbsent(name, k -> {
            synchronized (BACKEND_NAMES) {
                BACKEND_NAMES.add(k);
                return (byte) (BACKEND_NAMES.size() - 1);
            }
        });
    }

    private static String backendName(byte id) {
        synchronized (BACKEND_NAMES) {
            return BACKEND_NAMES.get(id);
        }
    }

    private static Recorder[] runLevel(String gateway, List<String> queries, int clients, int seconds,
                                       long timeoutMs, String runId) throws InterruptedException {
        Recorder[] rec = new Recorder[clients];
        long end = System.currentTimeMillis() + seconds * 1000L;
        CountDownLatch done = new CountDownLatch(clients);
        for (int u = 0; u < clients; u++) {
            int user = u;
            rec[u] = new Recorder();
            Thread t = new Thread(() -> {
                Random rnd = new Random(31L * user + clients);
                Recorder r = rec[user];
                while (System.currentTimeMillis() < end) {
                    String q = queries.get(rnd.nextInt(queries.size()));
                    String reqId = requestId(runId, clients, user, r.n + 1);
                    long t0 = System.currentTimeMillis();
                    long ns = System.nanoTime();
                    short status;
                    byte backend = 0, attempts = 0;
                    try {
                        HttpResponse<String> resp = Http.CLIENT.send(HttpRequest.newBuilder(URI.create(gateway + "/api/search?" + q))
                                .timeout(Duration.ofMillis(timeoutMs)).header("X-Request-Id", reqId).GET().build(),
                                HttpResponse.BodyHandlers.ofString());
                        status = (short) resp.statusCode();
                        backend = backendId(resp.headers().firstValue("X-Backend").orElse(""));
                        attempts = (byte) Integer.parseInt(resp.headers().firstValue("X-Attempts").orElse("0"));
                    } catch (HttpTimeoutException e) {
                        status = TIMEOUT;
                    } catch (IOException e) {
                        status = CONN_ERROR;
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    r.add(t0, (float) ((System.nanoTime() - ns) / 1e6), status, backend, attempts);
                    if (status <= 0 || status >= 500) {
                        try {
                            Thread.sleep(50); // sin servicio: no saturar con reintentos instantáneos
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                }
                done.countDown();
            }, "client-" + u);
            t.setDaemon(true);
            t.start();
        }
        done.await();
        return rec;
    }

    /** El X-Request-Id de cada petición se puede reconstruir: run, concurrencia, cliente y número. */
    private static String requestId(String runId, int clients, int user, int n) {
        return runId + "-c" + clients + "-u" + user + "-" + n;
    }

    private static void write(Path out, String runId, int c, int seconds, Recorder[] rec, boolean raw) throws IOException {
        int total = 0;
        for (Recorder r : rec) total += r.n;
        float[] okLat = new float[total];
        int ok = 0, timeouts = 0, retried = 0;
        Map<String, Integer> backends = new TreeMap<>();
        Map<Long, int[]> perSecondCounts = new TreeMap<>(); // segundo -> {ok, errores}
        Map<Long, Map<String, Integer>> perSecondBackends = new TreeMap<>();
        for (Recorder r : rec) {
            for (int i = 0; i < r.n; i++) {
                long sec = r.start[i] / 1000;
                int[] cnt = perSecondCounts.computeIfAbsent(sec, k -> new int[2]);
                if (r.status[i] == 200) {
                    okLat[ok++] = r.latency[i];
                    cnt[0]++;
                } else {
                    cnt[1]++;
                }
                if (r.status[i] == TIMEOUT) timeouts++;
                if (r.attempts[i] > 1) retried++;
                if (r.backend[i] != 0) {
                    String name = backendName(r.backend[i]);
                    backends.merge(name, 1, Integer::sum);
                    perSecondBackends.computeIfAbsent(sec, k -> new TreeMap<>()).merge(name, 1, Integer::sum);
                }
            }
        }
        double[] lat = new double[ok];
        for (int i = 0; i < ok; i++) lat[i] = okLat[i];
        Arrays.sort(lat);
        int errors = total - ok;
        String row = String.join(",", runId, Integer.toString(c), Integer.toString(seconds), Integer.toString(total),
                Integer.toString(ok), Integer.toString(errors), Integer.toString(timeouts), Integer.toString(retried),
                f(ok / (double) seconds), f(mean(lat)), f(pct(lat, 50)), f(pct(lat, 95)), f(pct(lat, 99)),
                f(lat.length == 0 ? Double.NaN : lat[lat.length - 1]), quote(backends.toString()));
        Http.appendCsv(out.resolve("search_summary.csv"),
                "run_id,concurrency,duration_s,requests,ok,errors,timeouts,retried,throughput_qps,mean_ms,p50_ms,p95_ms,p99_ms,max_ms,backends",
                List.of(row));
        System.out.printf("  c=%d  %.0f consultas/s  media %.2f ms  p95 %.2f ms  máx %.1f ms  errores %d  instancias %s%n",
                c, ok / (double) seconds, mean(lat), pct(lat, 95), lat.length == 0 ? Double.NaN : lat[lat.length - 1], errors, backends);

        // línea de tiempo: segundo a segundo (latencias de ese segundo, calculadas aparte)
        Map<Long, List<Float>> secLat = new TreeMap<>();
        for (Recorder r : rec) {
            for (int i = 0; i < r.n; i++) {
                if (r.status[i] == 200) secLat.computeIfAbsent(r.start[i] / 1000, k -> new ArrayList<>()).add(r.latency[i]);
            }
        }
        List<String> rows = new ArrayList<>();
        for (Map.Entry<Long, int[]> e : perSecondCounts.entrySet()) {
            List<Float> l = secLat.getOrDefault(e.getKey(), List.of());
            double[] sl = new double[l.size()];
            for (int i = 0; i < sl.length; i++) sl[i] = l.get(i);
            Arrays.sort(sl);
            rows.add(String.join(",", runId, Integer.toString(c), Long.toString(e.getKey()), Integer.toString(e.getValue()[0]),
                    Integer.toString(e.getValue()[1]), f(pct(sl, 95)), f(sl.length == 0 ? Double.NaN : sl[sl.length - 1]),
                    quote(perSecondBackends.getOrDefault(e.getKey(), Map.of()).toString())));
        }
        Http.appendCsv(out.resolve("search_timeline.csv"), "run_id,concurrency,epoch_s,ok,errors,p95_ms,max_ms,backends", rows);

        if (raw) {
            List<String> r = new ArrayList<>();
            for (int u = 0; u < rec.length; u++) {
                Recorder x = rec[u];
                for (int i = 0; i < x.n; i++) {
                    r.add(String.join(",", runId, Integer.toString(c), Long.toString(x.start[i]), f(x.latency[i]),
                            Integer.toString(x.status[i]), backendName(x.backend[i]), requestId(runId, c, u, i + 1),
                            Integer.toString(x.attempts[i])));
                }
            }
            Http.appendCsv(out.resolve("search_requests.csv"),
                    "run_id,concurrency,start_ms,latency_ms,status,backend,request_id,attempts", r);
        }
    }

    static double mean(double[] v) {
        return v.length == 0 ? Double.NaN : Arrays.stream(v).average().orElse(Double.NaN);
    }

    static double pct(double[] sorted, double p) {
        if (sorted.length == 0) return Double.NaN;
        int i = (int) Math.ceil(p / 100.0 * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(sorted.length - 1, i))];
    }

    static String f(double v) {
        return Double.isNaN(v) ? "" : String.format(java.util.Locale.ROOT, "%.3f", v);
    }

    private static String quote(String s) {
        return "\"" + s.replace("\"", "'") + "\"";
    }
}
