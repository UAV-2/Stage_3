package es.ulpgc.bigdata.searchengine.worker.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import es.ulpgc.bigdata.searchengine.common.cluster.WorkerInfo;
import es.ulpgc.bigdata.searchengine.worker.WorkerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Registro de workers vivos (mapa "workers"): cada worker publica su entrada cada 2 s con una
 * caducidad de 10 s. Si el proceso muere o se desconecta, su entrada desaparece sola; si se
 * apaga de forma ordenada, la borra él mismo. El gateway descubre así las instancias nuevas,
 * las sustituidas y las que se recuperan, sin configurar ninguna lista a mano.
 */
public final class Registry {
    private static final Logger LOG = LoggerFactory.getLogger(Registry.class);
    public static final long HEARTBEAT_MS = 2000;
    public static final long TTL_MS = 10_000;

    private final IMap<String, WorkerInfo> workers;
    private final WorkerConfig wc;
    private final Supplier<WorkerInfo> info;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "registry-heartbeat");
        t.setDaemon(true);
        return t;
    });

    public Registry(HazelcastInstance hz, WorkerConfig wc, Supplier<WorkerInfo> info) {
        this.workers = hz.getMap(Names.WORKERS);
        this.wc = wc;
        this.info = info;
    }

    public void start() {
        timer.scheduleWithFixedDelay(this::beat, 0, HEARTBEAT_MS, TimeUnit.MILLISECONDS);
    }

    /** Publica la entrada ya (por ejemplo, justo después de cambiar de roles). */
    public void beat() {
        try {
            WorkerInfo w = info.get();
            w.heartbeatAt = System.currentTimeMillis();
            workers.set(wc.workerId(), w, TTL_MS, TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            LOG.warn("No se pudo publicar el latido de {}: {}", wc.workerId(), e.toString());
        }
    }

    public void stop() {
        timer.shutdownNow();
        try {
            workers.delete(wc.workerId());
        } catch (RuntimeException ignored) {
            // el clúster puede no estar disponible al apagar
        }
    }

    public List<WorkerInfo> list() {
        List<WorkerInfo> out = new ArrayList<>(workers.values());
        out.sort(Comparator.comparing(w -> w.workerId));
        return out;
    }
}
