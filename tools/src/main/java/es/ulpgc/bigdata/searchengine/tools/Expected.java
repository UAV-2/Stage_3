package es.ulpgc.bigdata.searchengine.tools;

import es.ulpgc.bigdata.searchengine.common.Tokenizer;
import es.ulpgc.bigdata.searchengine.common.search.SearchEngine;
import es.ulpgc.bigdata.searchengine.common.search.SearchQuery;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Calcula los resultados esperados de las consultas con un índice de referencia en memoria.
 *
 *   --corpus DIR --ids 1-100 [--queries fichero] --out expected.json
 *
 * Para cada consulta guarda el total y la lista ordenada (book_id, score) de la primera página.
 */
final class Expected {
    private Expected() {}

    static int run(Args a) throws Exception {
        Path corpus = a.path("corpus", "cache");
        List<Integer> ids = a.ids("ids", "1-100");
        List<String> queries = LoadGen.queries(a);
        Path out = a.path("out", "results/expected.json");
        MemoryIndex index = MemoryIndex.build(corpus, ids, Tokenizer.standard());
        SearchEngine engine = new SearchEngine(index, Tokenizer.standard(), "reference");
        List<Map<String, Object>> answers = new ArrayList<>();
        for (String q : queries) answers.add(answer(engine, q));
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("corpus", corpus.toAbsolutePath().toString());
        doc.put("ids_requested", ids.size());
        doc.put("books_indexed", index.books().size());
        doc.put("book_ids", new ArrayList<>(index.books().keySet()));
        doc.put("created_at", System.currentTimeMillis());
        doc.put("queries", answers);
        Http.writeJson(out, doc);
        System.out.printf("Esperados de %d consultas sobre %d libros -> %s%n", queries.size(), index.books().size(), out.toAbsolutePath());
        return 0;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> answer(SearchEngine engine, String queryString) {
        Map<String, Object> res = engine.search(SearchQuery.parse(params(queryString)));
        List<Map<String, Object>> results = new ArrayList<>();
        for (Map<String, Object> r : (List<Map<String, Object>>) res.get("results")) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("book_id", r.get("book_id"));
            m.put("score", r.get("score"));
            results.add(m);
        }
        Map<String, Object> a = new LinkedHashMap<>();
        a.put("query", queryString);
        a.put("total", res.get("total"));
        a.put("results", results);
        return a;
    }

    static Map<String, String> params(String queryString) {
        Map<String, String> p = new HashMap<>();
        for (String kv : queryString.split("&")) {
            int i = kv.indexOf('=');
            if (i <= 0) continue;
            p.put(URLDecoder.decode(kv.substring(0, i), StandardCharsets.UTF_8),
                    URLDecoder.decode(kv.substring(i + 1), StandardCharsets.UTF_8));
        }
        return p;
    }
}
