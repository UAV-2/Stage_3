package es.ulpgc.bigdata.searchengine.worker.index;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.multimap.MultiMap;
import es.ulpgc.bigdata.searchengine.common.BookMetadata;
import es.ulpgc.bigdata.searchengine.worker.cluster.Names;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Diseño B: un índice distribuido en memoria.
 *
 * Los postings viven en el MultiMap "postings" (término -> {bookId, tf}), que Hazelcast reparte
 * por hash del término entre las particiones de todos los miembros, con INDEX_BACKUPS copias en
 * otros miembros. Los metadatos van al mapa "metadata". Un libro se escribe entero (todos sus
 * postings con putAll, que agrupa los envíos por partición) y solo después se publica en el
 * manifest: hasta entonces la búsqueda lo ignora.
 *
 * Escribir el mismo libro dos veces no duplica nada: el MultiMap usa un SET de valores y cada
 * posting (bookId, tf) es siempre el mismo valor.
 */
public final class DistributedIndexBackend implements IndexBackend {
    private final MultiMap<String, Long> postings;
    private final IMap<Integer, BookMetadata> metadata;
    private final IMap<String, Manifest> manifest;
    private final String workerId;

    public DistributedIndexBackend(HazelcastInstance hz, String workerId) {
        this.postings = hz.getMultiMap(Names.POSTINGS);
        this.metadata = hz.getMap(Names.METADATA);
        this.manifest = hz.getMap(Names.MANIFEST);
        this.workerId = workerId;
    }

    /** Un posting cabe en un long: bookId en los 32 bits altos y tf en los bajos. */
    public static long pack(int bookId, int tf) {
        return ((long) bookId << 32) | (tf & 0xffffffffL);
    }

    public static int bookOf(long posting) {
        return (int) (posting >>> 32);
    }

    public static int tfOf(long posting) {
        return (int) posting;
    }

    @Override
    public int stage(int bookId, BookMetadata meta, Map<String, Integer> tf) throws Exception {
        Map<String, Collection<? extends Long>> batch = new HashMap<>(tf.size() * 2);
        for (Map.Entry<String, Integer> e : tf.entrySet()) batch.put(e.getKey(), List.of(pack(bookId, e.getValue())));
        postings.putAllAsync(batch).toCompletableFuture().get(120, TimeUnit.SECONDS);
        metadata.set(bookId, meta);
        return tf.size();
    }

    @Override
    public PublishProcessor.Result publish(List<Integer> bookIds) {
        return manifest.executeOnKey(Names.MANIFEST_KEY, new PublishProcessor(bookIds, null, workerId));
    }

    @Override
    public void discard(List<Integer> bookIds) {
        // Los postings escritos no se borran: no son visibles hasta que se publique el libro,
        // y al reintentar se escriben los mismos valores.
    }

    @Override
    public String describe() {
        return "B: índice distribuido en la memoria del clúster (MultiMap 'postings')";
    }
}
