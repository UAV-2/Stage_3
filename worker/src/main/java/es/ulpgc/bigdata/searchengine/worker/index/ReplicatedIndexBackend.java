package es.ulpgc.bigdata.searchengine.worker.index;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import es.ulpgc.bigdata.searchengine.common.BookMetadata;
import es.ulpgc.bigdata.searchengine.worker.cluster.Names;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Diseño A: copias locales completas del índice.
 *
 * El indexador junta los libros de una tanda en un segmento (postings + metadatos), lo sube al
 * mapa "segments" (con copia de seguridad) y después lo publica en el manifest. Cada nodo de
 * búsqueda descarga los segmentos nuevos a su disco y responde las consultas solo con su copia
 * local ({@link es.ulpgc.bigdata.searchengine.worker.search.LocalReplica}).
 *
 * Si la publicación no añade ningún libro nuevo (otro indexador ya los publicó), el segmento
 * se borra para no dejar huérfanos.
 */
public final class ReplicatedIndexBackend implements IndexBackend {
    private record Staged(BookMetadata metadata, Map<String, Integer> tf) {}

    private final IMap<String, byte[]> segments;
    private final IMap<String, Manifest> manifest;
    private final String workerId;
    private final Map<Integer, Staged> staged = new ConcurrentHashMap<>();
    private final AtomicLong seq = new AtomicLong();
    private final AtomicLong bytesPublished = new AtomicLong();

    public ReplicatedIndexBackend(HazelcastInstance hz, String workerId) {
        this.segments = hz.getMap(Names.SEGMENTS);
        this.manifest = hz.getMap(Names.MANIFEST);
        this.workerId = workerId;
    }

    @Override
    public int stage(int bookId, BookMetadata metadata, Map<String, Integer> tf) {
        staged.put(bookId, new Staged(metadata, tf));
        return tf.size();
    }

    @Override
    public PublishProcessor.Result publish(List<Integer> bookIds) {
        Map<Integer, BookMetadata> metas = new HashMap<>();
        Map<String, Map<Integer, Integer>> postings = new HashMap<>();
        for (Integer id : bookIds) {
            Staged s = staged.get(id);
            if (s == null) continue;
            metas.put(id, s.metadata());
            for (Map.Entry<String, Integer> e : s.tf().entrySet()) {
                postings.computeIfAbsent(e.getKey(), k -> new HashMap<>()).put(id, e.getValue());
            }
        }
        String segmentId = "seg-" + workerId + "-" + seq.incrementAndGet() + "-" + UUID.randomUUID().toString().substring(0, 8);
        byte[] bytes = SegmentCodec.encode(metas, postings);
        segments.set(segmentId, bytes);
        PublishProcessor.Result r = manifest.executeOnKey(Names.MANIFEST_KEY,
                new PublishProcessor(List.copyOf(metas.keySet()), segmentId, workerId));
        if (r.added().isEmpty()) segments.delete(segmentId);
        else bytesPublished.addAndGet(bytes.length);
        bookIds.forEach(staged::remove);
        return r;
    }

    @Override
    public void discard(List<Integer> bookIds) {
        bookIds.forEach(staged::remove);
    }

    @Override
    public String describe() {
        return "A: segmentos replicados en cada nodo de búsqueda (" + bytesPublished.get() + " bytes publicados por este worker)";
    }
}
