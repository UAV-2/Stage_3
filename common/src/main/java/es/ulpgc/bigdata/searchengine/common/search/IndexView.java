package es.ulpgc.bigdata.searchengine.common.search;

import es.ulpgc.bigdata.searchengine.common.BookMetadata;

import java.util.Collection;
import java.util.Map;

/**
 * Lo que necesita la búsqueda del índice, con una implementación por diseño:
 *   A  {@link LocalReplica}: copia local completa, sin red al consultar.
 *   B  {@link DistributedView}: cada consulta lee los postings del clúster (acceso remoto).
 * El motor de búsqueda ({@link SearchEngine}) es el mismo para los dos, así que las respuestas
 * son comparables: misma tokenización, mismo ranking, mismos filtros.
 */
public interface IndexView {

    void start();

    void stop();

    /** Versión publicada que usa esta consulta (no cambia mientras dura). */
    Snapshot snapshot();

    /** bookId -> tf de los libros publicados en esa versión que contienen el término. */
    Map<Integer, Integer> postings(Snapshot s, String term);

    Map<Integer, BookMetadata> metadata(Snapshot s, Collection<Integer> ids);

    Map<String, Object> filterValues(Snapshot s);

    Readiness readiness();

    Map<String, Object> stats();

    /** Borra el estado local (al reiniciar un experimento). */
    void reset();

    /**
     * ¿Puede esta instancia responder con el estado publicado del índice?
     * localVersion: versión que tiene cargada; clusterVersion: última versión publicada vista.
     */
    record Readiness(boolean ready, String reason, long localVersion, long clusterVersion, long lagMs) {}
}
