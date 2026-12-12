package es.ulpgc.bigdata.searchengine.tools;

import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import es.ulpgc.bigdata.searchengine.common.http.Json;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;

/** Utilidades HTTP y de ficheros de resultados para las herramientas. */
final class Http {
    static final HttpClient CLIENT = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(2)).build();

    private Http() {}

    static HttpResponse<String> get(String url, long timeoutMs) throws IOException, InterruptedException {
        return CLIENT.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofMillis(timeoutMs)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    static JsonElement getJson(String url) throws IOException, InterruptedException {
        HttpResponse<String> r = get(url, 30_000);
        if (r.statusCode() != 200) throw new IOException("GET " + url + " -> HTTP " + r.statusCode() + ": " + r.body());
        return JsonParser.parseString(r.body());
    }

    static JsonElement post(String url, byte[] body) throws IOException, InterruptedException {
        // 120 s: en una wifi lenta, vaciar el clúster o crear muchas tareas pasa de 30 s
        HttpResponse<String> r = CLIENT.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(120))
                .POST(body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(body))
                .build(), HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() / 100 != 2) throw new IOException("POST " + url + " -> HTTP " + r.statusCode() + ": " + r.body());
        return JsonParser.parseString(r.body());
    }

    /** Añade filas a un CSV; escribe la cabecera si el fichero es nuevo. */
    static void appendCsv(Path file, String header, Iterable<String> rows) throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        boolean fresh = !Files.exists(file);
        StringBuilder sb = new StringBuilder();
        if (fresh) sb.append(header).append('\n');
        for (String r : rows) sb.append(r).append('\n');
        Files.writeString(file, sb.toString(), StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    static void writeJson(Path file, Object value) throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        Files.writeString(file, Json.PRETTY.toJson(value), StandardCharsets.UTF_8);
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
