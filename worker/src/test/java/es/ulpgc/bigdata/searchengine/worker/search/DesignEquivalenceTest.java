package es.ulpgc.bigdata.searchengine.worker.search;

import es.ulpgc.bigdata.searchengine.common.HeaderParser;
import es.ulpgc.bigdata.searchengine.common.Tokenizer;
import es.ulpgc.bigdata.searchengine.common.search.IndexView;
import es.ulpgc.bigdata.searchengine.common.search.SearchEngine;
import es.ulpgc.bigdata.searchengine.common.search.SearchQuery;
import es.ulpgc.bigdata.searchengine.worker.TestCluster;
import es.ulpgc.bigdata.searchengine.worker.index.DistributedIndexBackend;
import es.ulpgc.bigdata.searchengine.worker.index.IndexBackend;
import es.ulpgc.bigdata.searchengine.worker.index.ReplicatedIndexBackend;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Los dos diseños deben devolver exactamente lo mismo para el mismo estado publicado: el
 * diseño A desde la copia local del otro miembro y el B leyendo el índice distribuido.
 */
class DesignEquivalenceTest {
    @TempDir
    Path tmp;

    private static final String[][] BOOKS = {
            {"1", "Moby Dick", "Herman Melville", "English", "the white whale and the sea captain whale whale"},
            {"2", "Treasure Island", "Robert Louis Stevenson", "English", "island treasure captain sea sea pirate"},
            {"3", "Le Tour du monde", "Jules Verne", "French", "voyage monde sea captain"},
    };
    private static final List<String> QUERIES = List.of("q=whale", "q=sea", "q=captain&language=en",
            "q=sea&author=verne", "q=nothingatall", "q=sea&limit=1&offset=1");

    @Test
    void designsAAndBAnswerTheSame() throws Exception {
        Map<String, Map<String, Object>> a = answers("A");
        Map<String, Map<String, Object>> b = answers("B");
        for (String q : QUERIES) {
            assertEquals(strip(a.get(q)), strip(b.get(q)), "consulta " + q);
        }
        assertEquals(1, ((List<?>) a.get("q=whale").get("results")).size());
        assertEquals(3, a.get("q=sea").get("total"));
    }

    private Map<String, Map<String, Object>> answers(String design) throws Exception {
        Tokenizer tok = Tokenizer.standard();
        try (TestCluster c = new TestCluster(design, 2, tmp.resolve(design))) {
            IndexBackend backend = design.equals("A")
                    ? new ReplicatedIndexBackend(c.member(0), "t1") : new DistributedIndexBackend(c.member(0), "t1");
            for (String[] book : BOOKS) {
                int id = Integer.parseInt(book[0]);
                String header = "Title: " + book[1] + "\nAuthor: " + book[2] + "\nLanguage: " + book[3] + "\n";
                backend.stage(id, HeaderParser.parse(id, header), tok.termFrequencies(book[4]));
            }
            backend.publish(List.of(1, 2, 3));
            // la búsqueda se hace en el OTRO miembro
            IndexView view;
            if (design.equals("A")) {
                LocalReplica r = new LocalReplica(c.member(1), c.config(1));
                r.sync();
                view = r;
            } else {
                view = new DistributedView(c.member(1), c.config(1));
                view.start();
                long until = System.currentTimeMillis() + 5000;
                while (view.snapshot().totalBooks() < 3 && System.currentTimeMillis() < until) Thread.sleep(50);
            }
            assertTrue(view.snapshot().totalBooks() == 3, "el miembro 2 ve la versión publicada");
            SearchEngine engine = new SearchEngine(view, tok, "t2");
            Map<String, Map<String, Object>> out = new java.util.HashMap<>();
            for (String q : QUERIES) out.put(q, engine.search(SearchQuery.parse(params(q))));
            view.stop();
            return out;
        }
    }

    private static Map<String, Object> strip(Map<String, Object> r) {
        Map<String, Object> m = new java.util.LinkedHashMap<>(r);
        m.remove("index_version");
        return m;
    }

    private static Map<String, String> params(String q) {
        Map<String, String> p = new java.util.HashMap<>();
        for (String kv : q.split("&")) p.put(kv.substring(0, kv.indexOf('=')), kv.substring(kv.indexOf('=') + 1));
        return p;
    }
}
