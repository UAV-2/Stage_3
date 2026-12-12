package es.ulpgc.bigdata.searchengine.worker.index;

import com.hazelcast.map.EntryProcessor;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Publicación atómica: añade libros al manifest y sube la versión en una sola operación.
 * Hazelcast la ejecuta en el miembro dueño de la clave "current", de una en una, así que
 * dos indexadores que publican a la vez nunca se pisan (sustituye al FileLock del Stage 2,
 * que solo valía en una máquina).
 *
 * Los libros que ya estaban publicados se devuelven como "skipped" y no cambian: publicar
 * dos veces el mismo libro no crea duplicados.
 */
public final class PublishProcessor implements EntryProcessor<String, Manifest, PublishProcessor.Result> {
    private final List<Integer> bookIds;
    private final String segmentId;
    private final String by;

    public PublishProcessor(List<Integer> bookIds, String segmentId, String by) {
        this.bookIds = new ArrayList<>(bookIds);
        this.segmentId = segmentId;
        this.by = by;
    }

    @Override
    public Result process(Map.Entry<String, Manifest> e) {
        Manifest m = e.getValue() == null ? Manifest.empty() : e.getValue();
        List<Integer> added = new ArrayList<>();
        List<Integer> skipped = new ArrayList<>();
        for (Integer id : bookIds) {
            if (m.books.containsKey(id)) skipped.add(id);
            else added.add(id);
        }
        if (added.isEmpty()) return new Result(m.version, added, skipped);
        m.version++;
        String where = segmentId != null ? segmentId : "v" + m.version;
        for (Integer id : added) m.books.put(id, where);
        if (segmentId != null) m.segments.add(segmentId);
        m.updatedAt = System.currentTimeMillis();
        m.updatedBy = by;
        e.setValue(m);
        return new Result(m.version, added, skipped);
    }

    /** Versión resultante y qué libros se han publicado ahora o ya lo estaban. */
    public record Result(long version, List<Integer> added, List<Integer> skipped) implements Serializable {}
}
