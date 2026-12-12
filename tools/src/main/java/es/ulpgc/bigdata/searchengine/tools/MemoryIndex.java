package es.ulpgc.bigdata.searchengine.tools;

import es.ulpgc.bigdata.searchengine.common.BookMetadata;
import es.ulpgc.bigdata.searchengine.common.GutenbergText;
import es.ulpgc.bigdata.searchengine.common.HeaderParser;
import es.ulpgc.bigdata.searchengine.common.Tokenizer;
import es.ulpgc.bigdata.searchengine.common.search.FilterValues;
import es.ulpgc.bigdata.searchengine.common.search.IndexView;
import es.ulpgc.bigdata.searchengine.common.search.Snapshot;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Índice de referencia en memoria, construido en un solo proceso a partir del corpus local con
 * las mismas reglas (GutenbergText, HeaderParser, Tokenizer) y el mismo motor de búsqueda que
 * los workers. Sus respuestas son los resultados esperados con los que se comprueba que los
 * dos diseños devuelven lo correcto.
 */
final class MemoryIndex implements IndexView {
    private final Map<String, Map<Integer, Integer>> postings = new HashMap<>();
    private final Map<Integer, BookMetadata> metadata = new HashMap<>();
    private final Map<Integer, String> books = new LinkedHashMap<>();

    static MemoryIndex build(Path corpus, List<Integer> ids, Tokenizer tokenizer) throws IOException {
        MemoryIndex m = new MemoryIndex();
        for (int id : ids) {
            Optional<byte[]> raw = read(corpus, id);
            if (raw.isEmpty()) continue;
            Optional<GutenbergText.Parts> parts = GutenbergText.split(raw.get());
            if (parts.isEmpty()) continue;
            m.metadata.put(id, HeaderParser.parse(id, parts.get().header()));
            for (Map.Entry<String, Integer> e : tokenizer.termFrequencies(parts.get().body()).entrySet()) {
                m.postings.computeIfAbsent(e.getKey(), k -> new HashMap<>()).put(id, e.getValue());
            }
            m.books.put(id, "mem");
        }
        return m;
    }

    /** Mismo criterio que el origen "local:" de los workers: &lt;id&gt;.txt o pg&lt;id&gt;.txt. */
    static Optional<byte[]> read(Path corpus, int id) throws IOException {
        for (String name : new String[]{id + ".txt", "pg" + id + ".txt"}) {
            Path p = corpus.resolve(name);
            if (Files.exists(p)) return Optional.of(Files.readAllBytes(p));
        }
        return Optional.empty();
    }

    Map<Integer, String> books() {
        return books;
    }

    @Override public void start() {}
    @Override public void stop() {}
    @Override public void reset() {}

    @Override
    public Snapshot snapshot() {
        return new Snapshot(1, books, null, 0);
    }

    @Override
    public Map<Integer, Integer> postings(Snapshot s, String term) {
        return postings.getOrDefault(term, Map.of());
    }

    @Override
    public Map<Integer, BookMetadata> metadata(Snapshot s, Collection<Integer> ids) {
        Map<Integer, BookMetadata> out = new HashMap<>();
        for (Integer id : ids) if (metadata.containsKey(id)) out.put(id, metadata.get(id));
        return out;
    }

    @Override
    public Map<String, Object> filterValues(Snapshot s) {
        return FilterValues.compute(metadata.values());
    }

    @Override
    public Readiness readiness() {
        return new Readiness(true, "OK", 1, 1, 0);
    }

    @Override
    public Map<String, Object> stats() {
        return Map.of("books", books.size(), "terms", postings.size());
    }
}
