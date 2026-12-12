package es.ulpgc.bigdata.searchengine.worker.index;

import es.ulpgc.bigdata.searchengine.common.BookMetadata;

import java.util.List;
import java.util.Map;

/**
 * Dónde y cómo se guarda el índice: es la decisión que cambia entre los dos diseños.
 *
 *   A  {@link ReplicatedIndexBackend}: cada publicación es un segmento inmutable que se copia
 *      entero a todos los nodos de búsqueda (copias locales completas).
 *   B  {@link DistributedIndexBackend}: un único índice lógico repartido en la memoria del
 *      clúster (término -> postings), con copias de seguridad en otros nodos.
 *
 * En los dos, un libro solo se puede buscar cuando se publica en el manifest.
 */
public interface IndexBackend {
    /** Prepara un libro para la próxima publicación. Devuelve cuántos postings genera. */
    int stage(int bookId, BookMetadata metadata, Map<String, Integer> termFrequencies) throws Exception;

    /** Hace buscables los libros preparados (todos o ninguno) y devuelve la nueva versión. */
    PublishProcessor.Result publish(List<Integer> bookIds) throws Exception;

    /** Olvida libros preparados que no se han podido publicar (se reintentarán). */
    void discard(List<Integer> bookIds);

    String describe();
}
