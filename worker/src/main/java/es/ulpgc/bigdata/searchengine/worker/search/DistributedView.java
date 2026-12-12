package es.ulpgc.bigdata.searchengine.worker.search;

import com.hazelcast.cluster.ClusterState;
import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;
import com.hazelcast.multimap.MultiMap;
import es.ulpgc.bigdata.searchengine.common.BookMetadata;
import es.ulpgc.bigdata.searchengine.common.search.FilterValues;
import es.ulpgc.bigdata.searchengine.common.search.IndexView;
import es.ulpgc.bigdata.searchengine.common.search.Snapshot;
import es.ulpgc.bigdata.searchengine.worker.WorkerConfig;
import es.ulpgc.bigdata.searchengine.worker.cluster.Names;
import es.ulpgc.bigdata.searchengine.worker.index.DistributedIndexBackend;
import es.ulpgc.bigdata.searchengine.worker.index.Manifest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Diseño B: la búsqueda lee el índice distribuido del clúster.
 *
 * Cada término de la consulta es una lectura del MultiMap "postings", que Hazelcast envía al
 * miembro dueño de la partición de ese término (puede ser este nodo o cualquier otro). De los
 * postings se quedan solo los libros publicados en la versión de la consulta. El manifest se
 * mantiene al día en este nodo con un aviso de cambios (y una comprobación cada REFRESH_MS),
 * así que un libro publicado es visible casi al instante.
 *
 * Readiness: lista si el nodo está en un clúster ACTIVE y ha podido leer el manifest hace
 * menos de MAX_STALE_MS. Sin el clúster no puede responder: no tiene copia propia del índice.
 */
public final class DistributedView implements IndexView {
    private static final Logger LOG = LoggerFactory.getLogger(DistributedView.class);

    private final HazelcastInstance hz;
    private final WorkerConfig wc;
    private final IMap<String, Manifest> manifests;
    private final MultiMap<String, Long> postings;
    private final IMap<Integer, BookMetadata> metadata;
    private final AtomicReference<Snapshot> current = new AtomicReference<>();
    private final AtomicLong remoteLookups = new AtomicLong();
    private volatile long lastSyncOk;
    private volatile boolean running;
    private volatile Map<String, Object> filterCache;
    private volatile long filterCacheVersion = -1;
    private UUID listenerId;
    private ScheduledExecutorService poller;

    public DistributedView(HazelcastInstance hz, WorkerConfig wc) {
        this.hz = hz;
        this.wc = wc;
        this.manifests = hz.getMap(Names.MANIFEST);
        this.postings = hz.getMultiMap(Names.POSTINGS);
        this.metadata = hz.getMap(Names.METADATA);
    }

    @Override
    public synchronized void start() {
        if (running) return;
        running = true;
        try {
            listenerId = manifests.addEntryListener(new Listener(), true);
        } catch (RuntimeException e) {
            LOG.warn("Sin aviso de cambios del manifest: {}", e.toString());
        }
        poller = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "manifest-poll");
            t.setDaemon(true);
            return t;
        });
        poller.scheduleWithFixedDelay(this::refresh, 0, wc.refreshMs(), TimeUnit.MILLISECONDS);
    }

    @Override
    public synchronized void stop() {
        running = false;
        if (poller != null) poller.shutdownNow();
        if (listenerId != null) {
            try {
                manifests.removeEntryListener(listenerId);
            } catch (RuntimeException ignored) {
                // clúster no disponible
            }
            listenerId = null;
        }
    }

    private final class Listener implements EntryAddedListener<String, Manifest>, EntryUpdatedListener<String, Manifest> {
        @Override
        public void entryAdded(EntryEvent<String, Manifest> event) {
            apply(event.getValue());
        }

        @Override
        public void entryUpdated(EntryEvent<String, Manifest> event) {
            apply(event.getValue());
        }
    }

    private void refresh() {
        try {
            Manifest m = manifests.get(Names.MANIFEST_KEY);
            apply(m == null ? Manifest.empty() : m);
        } catch (RuntimeException e) {
            LOG.debug("No se pudo leer el manifest: {}", e.toString());
        }
    }

    private void apply(Manifest m) {
        if (m == null) return;
        lastSyncOk = System.currentTimeMillis();
        Snapshot cur = current.get();
        // nunca se vuelve a una versión anterior, salvo que el índice se haya vaciado (reset)
        if (cur == null || m.version > cur.version() || (m.version < cur.version() && m.books.isEmpty())) {
            current.set(new Snapshot(m.version, Map.copyOf(m.books), null, System.currentTimeMillis()));
        }
    }

    @Override
    public Snapshot snapshot() {
        Snapshot s = current.get();
        return s != null ? s : new Snapshot(0, Map.of(), null, 0);
    }

    @Override
    public Map<Integer, Integer> postings(Snapshot s, String term) {
        remoteLookups.incrementAndGet();
        Map<Integer, Integer> out = new HashMap<>();
        for (Long p : postings.get(term)) {
            int id = DistributedIndexBackend.bookOf(p);
            if (s.books().containsKey(id)) out.put(id, DistributedIndexBackend.tfOf(p));
        }
        return out;
    }

    @Override
    public Map<Integer, BookMetadata> metadata(Snapshot s, Collection<Integer> ids) {
        if (ids.isEmpty()) return Map.of();
        remoteLookups.incrementAndGet();
        return new HashMap<>(metadata.getAll(new HashSet<>(ids)));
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
        long local = s == null ? -1 : s.version();
        long now = System.currentTimeMillis();
        if (!running) return new Readiness(false, "SEARCH_ROLE_DISABLED", local, local, 0);
        if (!hz.getLifecycleService().isRunning()) return new Readiness(false, "NOT_IN_CLUSTER", local, local, 0);
        ClusterState state;
        try {
            state = hz.getCluster().getClusterState();
        } catch (RuntimeException e) {
            return new Readiness(false, "CLUSTER_UNREACHABLE", local, local, now - lastSyncOk);
        }
        if (state != ClusterState.ACTIVE) return new Readiness(false, "CLUSTER_" + state, local, local, 0);
        if (s == null) return new Readiness(false, "MANIFEST_NOT_LOADED", local, local, 0);
        if (now - lastSyncOk > wc.maxStaleMs())
            return new Readiness(false, "CLUSTER_UNREACHABLE", local, local, now - lastSyncOk);
        return new Readiness(true, "OK", local, local, 0);
    }

    @Override
    public Map<String, Object> stats() {
        Snapshot s = current.get();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("design", "B (índice distribuido en memoria)");
        out.put("local_version", s == null ? null : s.version());
        out.put("books_searchable", s == null ? 0 : s.totalBooks());
        out.put("remote_lookups", remoteLookups.get());
        out.put("version_loaded_at", s == null ? null : s.loadedAt());
        return out;
    }

    @Override
    public void reset() {
        current.set(null);
        filterCache = null;
        filterCacheVersion = -1;
    }
}
