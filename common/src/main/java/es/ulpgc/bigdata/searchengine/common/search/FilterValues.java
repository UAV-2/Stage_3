package es.ulpgc.bigdata.searchengine.common.search;

import es.ulpgc.bigdata.searchengine.common.BookMetadata;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Valores para los filtros del front-end (GET /search/filters), iguales en los dos diseños. */
public final class FilterValues {
    private FilterValues() {}

    public static Map<String, Object> compute(Collection<BookMetadata> books) {
        Map<String, Integer> langs = new HashMap<>();
        Map<String, Integer> authors = new HashMap<>();
        Integer min = null, max = null;
        for (BookMetadata m : books) {
            if (m == null) continue;
            if (m.language() != null) langs.merge(m.language(), 1, Integer::sum);
            if (m.author() != null) authors.merge(m.author(), 1, Integer::sum);
            if (m.year() != null) {
                min = min == null ? m.year() : Math.min(min, m.year());
                max = max == null ? m.year() : Math.max(max, m.year());
            }
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("languages", top(langs, Integer.MAX_VALUE, "code"));
        Map<String, Object> years = new LinkedHashMap<>();
        years.put("min", min);
        years.put("max", max);
        out.put("years", years);
        out.put("top_authors", top(authors, 50, "name"));
        return out;
    }

    private static List<Map<String, Object>> top(Map<String, Integer> counts, int limit, String key) {
        List<Map.Entry<String, Integer>> list = new ArrayList<>(counts.entrySet());
        list.sort((a, b) -> {
            int c = Integer.compare(b.getValue(), a.getValue());
            return c != 0 ? c : a.getKey().compareTo(b.getKey());
        });
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, Integer> e : list.subList(0, Math.min(limit, list.size()))) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put(key, e.getKey());
            m.put("books", e.getValue());
            out.add(m);
        }
        return out;
    }
}
