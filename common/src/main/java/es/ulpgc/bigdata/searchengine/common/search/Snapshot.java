package es.ulpgc.bigdata.searchengine.common.search;

import java.util.Map;

/**
 * Una versión publicada del índice, fija durante toda una consulta.
 *   books  bookId -> segmento (A) o "v&lt;versión&gt;" (B): solo estos libros se pueden buscar
 *   state  datos propios del diseño (en A, los segmentos cargados de esa versión)
 */
public record Snapshot(long version, Map<Integer, String> books, Object state, long loadedAt) {
    public int totalBooks() {
        return books.size();
    }
}
