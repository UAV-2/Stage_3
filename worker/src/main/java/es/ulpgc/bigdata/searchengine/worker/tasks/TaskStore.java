package es.ulpgc.bigdata.searchengine.worker.tasks;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.EntryProcessor;
import com.hazelcast.map.IMap;
import com.hazelcast.query.Predicate;
import com.hazelcast.query.Predicates;
import es.ulpgc.bigdata.searchengine.worker.cluster.Names;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Cola de trabajo compartida sobre el mapa "tasks" de Hazelcast.
 *
 * Reservar una tarea es atómico: se hace con un EntryProcessor, que Hazelcast ejecuta en el
 * miembro dueño de esa clave, de una en una. Si dos workers intentan reservar la misma tarea,
 * solo uno lo consigue. La reserva caduca (leaseUntil): si el worker muere, otro la recoge.
 * Una tarea completada dos veces no estropea nada, porque ingerir e indexar son idempotentes.
 */
public final class TaskStore {
    private final IMap<String, Task> tasks;

    public TaskStore(HazelcastInstance hz) {
        this.tasks = hz.getMap(Names.TASKS);
    }

    /** Crea la tarea si no existe. Devuelve true si la ha creado ahora. */
    public boolean create(String type, int bookId) {
        return tasks.putIfAbsent(Task.id(type, bookId), Task.pending(type, bookId, System.currentTimeMillis())) == null;
    }

    public Task get(String id) {
        return tasks.get(id);
    }

    /**
     * Reserva una tarea de ese tipo que esté pendiente o cuya reserva haya caducado.
     * Se baraja la lista de candidatas para que varios workers no se peleen por la misma.
     */
    public Optional<Task> claim(String type, String workerId, String host, long leaseMs) {
        long now = System.currentTimeMillis();
        Predicate<String, Task> available = Predicates.and(
                Predicates.equal("type", type),
                Predicates.or(Predicates.equal("state", Task.PENDING),
                        Predicates.and(Predicates.equal("state", Task.CLAIMED), Predicates.lessThan("leaseUntil", now))));
        List<String> candidates = new ArrayList<>(tasks.keySet(available));
        if (candidates.isEmpty()) return Optional.empty();
        Collections.shuffle(candidates);
        for (String id : candidates.subList(0, Math.min(8, candidates.size()))) {
            Task t = tasks.executeOnKey(id, new Claim(workerId, host, leaseMs));
            if (t != null) return Optional.of(t);
        }
        return Optional.empty();
    }

    /** Marca la tarea como hecha. units = postings o bytes, para medir el rendimiento. */
    public void complete(String id, String workerId, String host, long units) {
        tasks.executeOnKey(id, new Complete(workerId, host, units));
    }

    /** Devuelve la tarea: otra vez PENDING si se puede reintentar, o FAILED si no. */
    public void release(String id, String workerId, String error, boolean retry, int maxAttempts) {
        tasks.executeOnKey(id, new Release(workerId, error, retry, maxAttempts));
    }

    /** Recuento por tipo y estado, por ejemplo {"INGEST": {"DONE": 98, "FAILED": 2}}. */
    public Map<String, Map<String, Integer>> counts() {
        Map<String, Map<String, Integer>> out = new TreeMap<>();
        for (Task t : tasks.values()) {
            out.computeIfAbsent(t.type, k -> new TreeMap<>()).merge(t.state, 1, Integer::sum);
        }
        return out;
    }

    public List<Task> list(String type, String state) {
        Predicate<String, Task> p = Predicates.alwaysTrue();
        if (type != null && state != null) p = Predicates.and(Predicates.equal("type", type), Predicates.equal("state", state));
        else if (type != null) p = Predicates.equal("type", type);
        else if (state != null) p = Predicates.equal("state", state);
        List<Task> out = new ArrayList<>(tasks.values(p));
        out.sort((a, b) -> a.id.compareTo(b.id));
        return out;
    }

    public Map<String, Object> summary() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("counts", counts());
        s.put("total", tasks.size());
        return s;
    }

    public void clear() {
        tasks.clear();
    }

    // ---------------------------------------------------------------- operaciones atómicas

    /** Reserva la tarea si está libre; devuelve una copia de la tarea reservada o null. */
    static final class Claim implements EntryProcessor<String, Task, Task> {
        private final String workerId;
        private final String host;
        private final long leaseMs;

        Claim(String workerId, String host, long leaseMs) {
            this.workerId = workerId;
            this.host = host;
            this.leaseMs = leaseMs;
        }

        @Override
        public Task process(Map.Entry<String, Task> e) {
            Task t = e.getValue();
            long now = System.currentTimeMillis();
            if (t == null) return null;
            boolean free = Task.PENDING.equals(t.state) || (Task.CLAIMED.equals(t.state) && t.leaseUntil < now);
            if (!free) return null;
            t.state = Task.CLAIMED;
            t.owner = workerId;
            t.ownerHost = host;
            t.leaseUntil = now + leaseMs;
            t.claimedAt = now;
            t.attempts++;
            String who = workerId + "@" + host;
            t.claimedBy = t.claimedBy == null || t.claimedBy.isEmpty() ? who : t.claimedBy + "," + who;
            e.setValue(t);
            return t.copy();
        }
    }

    static final class Complete implements EntryProcessor<String, Task, Void> {
        private final String workerId;
        private final String host;
        private final long units;

        Complete(String workerId, String host, long units) {
            this.workerId = workerId;
            this.host = host;
            this.units = units;
        }

        @Override
        public Void process(Map.Entry<String, Task> e) {
            Task t = e.getValue();
            if (t == null || Task.DONE.equals(t.state)) return null;
            t.state = Task.DONE;
            t.doneAt = System.currentTimeMillis();
            t.doneBy = workerId;
            t.doneHost = host;
            t.units = units;
            t.lastError = null;
            e.setValue(t);
            return null;
        }
    }

    static final class Release implements EntryProcessor<String, Task, Void> {
        private final String workerId;
        private final String error;
        private final boolean retry;
        private final int maxAttempts;

        Release(String workerId, String error, boolean retry, int maxAttempts) {
            this.workerId = workerId;
            this.error = error;
            this.retry = retry;
            this.maxAttempts = maxAttempts;
        }

        @Override
        public Void process(Map.Entry<String, Task> e) {
            Task t = e.getValue();
            if (t == null || Task.DONE.equals(t.state) || !workerId.equals(t.owner)) return null;
            t.state = retry && t.attempts < maxAttempts ? Task.PENDING : Task.FAILED;
            t.lastError = error;
            t.leaseUntil = 0;
            e.setValue(t);
            return null;
        }
    }
}
