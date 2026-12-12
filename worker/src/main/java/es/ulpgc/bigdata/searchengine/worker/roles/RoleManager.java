package es.ulpgc.bigdata.searchengine.worker.roles;

import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;
import es.ulpgc.bigdata.searchengine.common.http.ApiException;
import es.ulpgc.bigdata.searchengine.worker.WorkerConfig;
import es.ulpgc.bigdata.searchengine.worker.cluster.Names;
import es.ulpgc.bigdata.searchengine.worker.ingest.IngestRunner;
import es.ulpgc.bigdata.searchengine.worker.index.IndexRunner;
import es.ulpgc.bigdata.searchengine.common.search.IndexView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Roles de este worker: ingest, index y search. Todos los workers llevan el mismo software y
 * pueden hacer las tres cosas; qué hace cada uno en cada momento lo decide su asignación en el
 * mapa "assignments" (workerId -> "ingest,index,search").
 *
 * Al arrancar, si el worker no tiene asignación se usa ROLES. Después, cambiar la asignación
 * (POST /admin/roles desde cualquier nodo) activa o desactiva los roles en caliente: este
 * worker escucha los cambios de su clave y se adapta sin reiniciar ni cambiar código.
 */
public final class RoleManager {
    private static final Logger LOG = LoggerFactory.getLogger(RoleManager.class);
    public static final List<String> ALL = List.of("ingest", "index", "search");

    private final WorkerConfig wc;
    private final IMap<String, String> assignments;
    private final IngestRunner ingest;
    private final IndexRunner index;
    private final IndexView view;
    private final Runnable onChange;
    private volatile List<String> current = List.of();

    public RoleManager(HazelcastInstance hz, WorkerConfig wc, IngestRunner ingest, IndexRunner index,
                       IndexView view, Runnable onChange) {
        this.wc = wc;
        this.assignments = hz.getMap(Names.ASSIGNMENTS);
        this.ingest = ingest;
        this.index = index;
        this.view = view;
        this.onChange = onChange;
    }

    public void start() {
        ingest.start();
        index.start();
        assignments.putIfAbsent(wc.workerId(), normalize(wc.roles()));
        apply(assignments.get(wc.workerId()));
        assignments.addEntryListener(new Listener(), wc.workerId(), true);
    }

    private final class Listener implements EntryAddedListener<String, String>, EntryUpdatedListener<String, String> {
        @Override
        public void entryAdded(EntryEvent<String, String> e) {
            apply(e.getValue());
        }

        @Override
        public void entryUpdated(EntryEvent<String, String> e) {
            apply(e.getValue());
        }
    }

    private synchronized void apply(String roles) {
        List<String> want = parse(roles == null ? wc.roles() : roles);
        ingest.setActive(want.contains("ingest"));
        index.setActive(want.contains("index"));
        if (want.contains("search")) view.start();
        else view.stop();
        if (!want.equals(current)) LOG.info("Roles de {}: {}", wc.workerId(), want);
        current = want;
        onChange.run();
    }

    /** Cambia los roles de cualquier worker del clúster (él mismo los aplicará). */
    public String assign(String workerId, String roles) {
        String norm = normalize(roles);
        assignments.set(workerId, norm);
        return norm;
    }

    public List<String> roles() {
        return current;
    }

    public Map<String, String> allAssignments() {
        return new TreeMap<>(assignments);
    }

    static String normalize(String roles) {
        return String.join(",", parse(roles));
    }

    static List<String> parse(String roles) {
        Set<String> out = new LinkedHashSet<>();
        for (String r : roles.split(",")) {
            String role = r.trim().toLowerCase(Locale.ROOT);
            if (role.isEmpty() || role.equals("none")) continue;
            if (!ALL.contains(role)) throw ApiException.badRequest("INVALID_ROLE", "Rol desconocido: " + role + " (ingest, index, search)");
            out.add(role);
        }
        List<String> ordered = new ArrayList<>();
        for (String r : ALL) if (out.contains(r)) ordered.add(r);
        return List.copyOf(ordered);
    }
}
