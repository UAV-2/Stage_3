package es.ulpgc.bigdata.searchengine.worker.search;

import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;
import es.ulpgc.bigdata.searchengine.common.BookMetadata;
import es.ulpgc.bigdata.searchengine.common.search.FilterValues;
import es.ulpgc.bigdata.searchengine.common.search.IndexView;
import es.ulpgc.bigdata.searchengine.common.search.Snapshot;
import es.ulpgc.bigdata.searchengine.worker.WorkerConfig;
import es.ulpgc.bigdata.searchengine.worker.cluster.Names;
import es.ulpgc.bigdata.searchengine.worker.index.Manifest;
import es.ulpgc.bigdata.searchengine.worker.index.SegmentCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * Diseño A: copia local completa del índice en este nodo de búsqueda.
 *
 * Un hilo de sincronización lee el manifest publicado y descarga los segmentos que faltan del
 * mapa "segments" a DATA_DIR/replica (y a memoria). Solo cuando tiene TODOS los segmentos de
 * una versión cambia a ella, de golpe: una consulta nunca ve una versión a medias. Las
 * consultas no usan la red: todo sale de la copia local.
 *
 * Readiness: lista si tiene una versión cargada, habló con el clúster hace menos de
 * MAX_STALE_MS y, si hay una versión más nueva, no lleva más de MAX_LAG_MS sin cargarla.
 * Si el clúster cae, sigue respondiendo con su copia hasta MAX_STALE_MS.
 */
public final class LocalReplica implements IndexView {
    private static final Logger LOG = LoggerFactory.getLogger(LocalReplica.class);

    private final WorkerConfig wc;
    private final IMap<String, Manifest> manifests;
    private final IMap<String, byte[]> segments;
    private final Path dir;
    private final Map<String, SegmentCodec.Segment> loaded = new ConcurrentHashMap<>();
    private final AtomicReference<Snapshot> current = new AtomicReference<>();
    private final Object wake = new Object();
    private final AtomicLong bytesDownloaded = new AtomicLong();
    private final AtomicLong segmentsDownloaded = new AtomicLong();
    private volatile long clusterVersion = -1;
    private volatile long clusterVersionSeenAt;
    private volatile long lastSyncOk;
    private volatile String lastError;
    private volatile boolean running;
    private volatile Map<String, Object> filterCache;
    private volatile long filterCacheVersion = -1;
    private UUID listenerId;
    private Thread syncThread;

    public LocalReplica(HazelcastInstance hz, WorkerConfig wc) {
        this.wc = wc;
        this.manifests = hz.getMap(Names.MANIFEST);
        this.segments = hz.getMap(Names.SEGMENTS);
        this.dir = wc.dataDir().resolve("replica");
    }

    @Override
    public synchronized void start() {
        if (running) return;
        running = true;
        try {
            listenerId = manifests.addEntryListener(new Wake(), false);
        } catch (RuntimeException e) {
            LOG.warn("Sin aviso de cambios del manifest; se comprobará cada {} ms", wc.refreshMs());
        }
        syncThread = new Thread(this::loop, "replica-sync");
        syncThread.setDaemon(true);
        syncThread.start();
    }

    @Override
    public synchronized void stop() {
        running = false;
        if (listenerId != null) {
            try {
                manifests.removeEntryListener(listenerId);
            } catch (RuntimeException ignored) {
                // clúster no disponible
            }
            listenerId = null;
        }
        synchronized (wake) {
            wake.notifyAll();
        }
    }

    private final class Wake implements EntryAddedListener<String, Manifest>, EntryUpdatedListener<String, Manifest> {
        @Override
        public void entryAdded(EntryEvent<String, Manifest> event) {
            nudge();
        }

        @Override
        public void entryUpdated(EntryEvent<String, Manifest> event) {
            nudge();
        }
    }

    private void nudge() {
        synchronized (wake) {
            wake.notifyAll();
        }
    }

    private void loop() {
        long lastRepair = 0;
        while (running) {
            try {
                sync();
                if (System.currentTimeMillis() - lastRepair > 30_000) {
                    restoreMissingSegments();
                    lastRepair = System.currentTimeMillis();
                }
            } catch (RuntimeException e) {
                lastError = e.toString();
                LOG.warn("Sincronización de la réplica fallida: {}", e.toString());
            }
            synchronized (wake) {
                try {
                    wake.wait(wc.refreshMs());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * Cada nodo de búsqueda guarda todos los segmentos en su disco. Si el clúster ha perdido
     * alguno (cayeron a la vez su dueño y su copia de seguridad), se vuelve a subir desde aquí.
     */
    private void restoreMissingSegments() {
        for (String id : List.copyOf(loaded.keySet())) {
            if (segments.containsKey(id)) continue;
            try {
                Path file = dir.resolve(id + ".seg");
                if (Files.exists(file) && segments.putIfAbsent(id, Files.readAllBytes(file)) == null) {
                    LOG.info("Segmento {} recuperado en el clúster desde la copia local", id);
                }
            } catch (IOException e) {
                LOG.warn("No se pudo recuperar el segmento {}: {}", id, e.toString());
            }
        }
    }

    /** Trae la última versión publicada y, si tiene todos sus segmentos, cambia a ella. */
    void sync() {
        Manifest m = manifests.get(Names.MANIFEST_KEY);
        if (m == null) m = Manifest.empty();
        long now = System.currentTimeMillis();
        if (m.version != clusterVersion) {
            clusterVersion = m.version;
            clusterVersionSeenAt = now;
        }
        lastSyncOk = now;
        Snapshot cur = current.get();
        if (cur != null && cur.version() == m.version) return;
        Map<String, SegmentCodec.Segment> segs = new LinkedHashMap<>();
        for (String id : m.segments) {
            SegmentCodec.Segment s = loaded.get(id);
            if (s == null) s = load(id);
            if (s == null) {
                lastError = "SEGMENT_MISSING: " + id + " no está en el clúster";
                LOG.warn(lastError);
                return; // nos quedamos con la versión anterior, completa
            }
            segs.put(id, s);
        }
        current.set(new Snapshot(m.version, Map.copyOf(m.books), segs, System.currentTimeMillis()));
        lastError = null;
        Set<String> keep = segs.keySet();
        for (String id : List.copyOf(loaded.keySet())) {
            if (!keep.contains(id)) {
                loaded.remove(id);
                try {
                    Files.deleteIfExists(dir.resolve(id + ".seg"));
                } catch (IOException ignored) {
                    // se volverá a intentar en el siguiente reset
                }
            }
        }
        LOG.info("Réplica local en la versión {} ({} segmentos, {} libros)", m.version, segs.size(), m.books.size());
    }

    /** Carga un segmento: primero del disco local y, si no está, del clúster. */
    private SegmentCodec.Segment load(String id) {
        Path file = dir.resolve(id + ".seg");
        try {
            byte[] bytes;
            if (Files.exists(file)) {
                bytes = Files.readAllBytes(file);
            } else {
                bytes = segments.get(id);
                if (bytes == null) return null;
                Files.createDirectories(dir);
                Path tmp = dir.resolve(id + ".seg.tmp");
                Files.write(tmp, bytes);
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                bytesDownloaded.addAndGet(bytes.length);
                segmentsDownloaded.incrementAndGet();
            }
            SegmentCodec.Segment s = SegmentCodec.decode(id, bytes);
            loaded.put(id, s);
            return s;
        } catch (IOException e) {
            throw new IllegalStateException("No se pudo guardar el segmento " + id + ": " + e.getMessage(), e);
        }
    }

    @Override
    public Snapshot snapshot() {
        Snapshot s = current.get();
        return s != null ? s : new Snapshot(0, Map.of(), Map.of(), 0);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, SegmentCodec.Segment> segs(Snapshot s) {
        return (Map<String, SegmentCodec.Segment>) s.state();
    }

    @Override
    public Map<Integer, Integer> postings(Snapshot s, String term) {
        Map<Integer, Integer> out = new HashMap<>();
        for (SegmentCodec.Segment seg : segs(s).values()) {
            SegmentCodec.Postings p = seg.postings().get(term);
            if (p == null) continue;
            for (int i = 0; i < p.ids().length; i++) {
                int id = p.ids()[i];
                // un libro cuenta solo desde el segmento con el que se publicó
                if (seg.id().equals(s.books().get(id))) out.put(id, p.tfs()[i]);
            }
        }
        return out;
    }

    @Override
    public Map<Integer, BookMetadata> metadata(Snapshot s, Collection<Integer> ids) {
        Map<Integer, BookMetadata> out = new HashMap<>();
        Map<String, SegmentCodec.Segment> segs = segs(s);
        for (Integer id : ids) {
            String segId = s.books().get(id);
            SegmentCodec.Segment seg = segId == null ? null : segs.get(segId);
            if (seg != null && seg.metadata().containsKey(id)) out.put(id, seg.metadata().get(id));
        }
        return out;
    }

    @Override
    public Map<String, Object> filterValues(Snapshot s) {
        if (filterCacheVersion != s.version() || filterCache == null) {
            filterCache = FilterValues.compute(metadata(s, s.books().keySet()).values());
            filterCacheVersion = s.version();
        }
        return filterCache;
    }

    @Override
    public Readiness readiness() {
        Snapshot s = current.get();
        long now = System.currentTimeMillis();
        long local = s == null ? -1 : s.version();
        long lag = s != null && local < clusterVersion ? now - clusterVersionSeenAt : 0;
        if (!running) return new Readiness(false, "SEARCH_ROLE_DISABLED", local, clusterVersion, lag);
        if (s == null) return new Readiness(false, "INDEX_NOT_LOADED", local, clusterVersion, lag);
        if (now - lastSyncOk > wc.maxStaleMs())
            return new Readiness(false, "CLUSTER_UNREACHABLE", local, clusterVersion, now - lastSyncOk);
        if (lag > wc.maxLagMs()) return new Readiness(false, "INDEX_LAGGING", local, clusterVersion, lag);
        return new Readiness(true, "OK", local, clusterVersion, lag);
    }

    @Override
    public Map<String, Object> stats() {
        Snapshot s = current.get();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("design", "A (copia local completa)");
        out.put("local_version", s == null ? null : s.version());
        out.put("cluster_version", clusterVersion);
        out.put("books_searchable", s == null ? 0 : s.totalBooks());
        out.put("segments_loaded", loaded.size());
        out.put("local_index_bytes", loaded.values().stream().mapToLong(SegmentCodec.Segment::bytes).sum());
        out.put("bytes_downloaded", bytesDownloaded.get());
        out.put("segments_downloaded", segmentsDownloaded.get());
        out.put("version_loaded_at", s == null ? null : s.loadedAt());
        out.put("last_error", lastError);
        return out;
    }

    @Override
    public void reset() {
        current.set(null);
        loaded.clear();
        clusterVersion = -1;
        filterCache = null;
        filterCacheVersion = -1;
        if (!Files.isDirectory(dir)) return;
        try (Stream<Path> files = Files.list(dir)) {
            List<Path> all = new ArrayList<>(files.toList());
            for (Path p : all) Files.deleteIfExists(p);
        } catch (IOException e) {
            LOG.warn("No se pudo vaciar {}: {}", dir, e.toString());
        }
    }
}
