package es.ulpgc.bigdata.searchengine.worker.index;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;

/**
 * Estado PUBLICADO del índice (mapa "manifest", clave "current").
 *
 * Regla de visibilidad, igual en los dos diseños: un libro se puede buscar si y solo si
 * aparece en {@link #books}. Publicar es añadir libros aquí con una sola operación atómica,
 * que sube la versión. La búsqueda siempre trabaja con una versión completa del manifest.
 *
 *   books     bookId -> dónde están sus postings: el segmento (diseño A) o "v&lt;versión&gt;" (B)
 *   segments  diseño A: segmentos que forman esta versión, en orden de publicación
 */
public final class Manifest implements Serializable {
    public long version;
    public HashMap<Integer, String> books = new HashMap<>();
    public ArrayList<String> segments = new ArrayList<>();
    public long updatedAt;
    public String updatedBy;

    public static Manifest empty() {
        return new Manifest();
    }

    public Manifest copy() {
        Manifest m = new Manifest();
        m.version = version;
        m.books = new HashMap<>(books);
        m.segments = new ArrayList<>(segments);
        m.updatedAt = updatedAt;
        m.updatedBy = updatedBy;
        return m;
    }
}
