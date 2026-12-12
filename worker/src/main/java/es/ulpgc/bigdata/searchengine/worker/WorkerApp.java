package es.ulpgc.bigdata.searchengine.worker;

import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.topic.ITopic;
import es.ulpgc.bigdata.searchengine.common.Tokenizer;
import es.ulpgc.bigdata.searchengine.common.http.ServiceServer;
import es.ulpgc.bigdata.searchengine.worker.cluster.ClusterNode;
import es.ulpgc.bigdata.searchengine.worker.cluster.Names;
import es.ulpgc.bigdata.searchengine.worker.cluster.Registry;
import es.ulpgc.bigdata.searchengine.common.cluster.WorkerInfo;
import es.ulpgc.bigdata.searchengine.worker.index.DistributedIndexBackend;
import es.ulpgc.bigdata.searchengine.worker.index.IndexBackend;
import es.ulpgc.bigdata.searchengine.worker.index.IndexRunner;
import es.ulpgc.bigdata.searchengine.worker.index.ReplicatedIndexBackend;
import es.ulpgc.bigdata.searchengine.worker.ingest.IngestRunner;
import es.ulpgc.bigdata.searchengine.worker.roles.RoleManager;
import es.ulpgc.bigdata.searchengine.worker.search.DistributedView;
import es.ulpgc.bigdata.searchengine.common.search.IndexView;
import es.ulpgc.bigdata.searchengine.worker.search.LocalReplica;
import es.ulpgc.bigdata.searchengine.worker.search.SearchAudit;
import es.ulpgc.bigdata.searchengine.common.search.SearchEngine;
import es.ulpgc.bigdata.searchengine.worker.store.DocumentStore;
import es.ulpgc.bigdata.searchengine.worker.tasks.TaskStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Worker del Stage 3: un único proceso que puede ingerir, indexar y buscar.
 *
 *   java -jar worker/target/worker.jar          (configuración por variables de entorno,
 *                                                ver WorkerConfig y deploy/)
 *
 * Arranca un miembro de Hazelcast (el estado compartido del clúster), los tres roles (activos
 * según su asignación), la API HTTP interna y el latido del registro que usa el gateway.
 */
public final class WorkerApp {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerApp.class);

    private WorkerApp() {}

    public static void main(String[] args) {
        try {
            start();
        } catch (Throwable e) {
            // Sin esto, los hilos de Hazelcast mantendrían vivo un miembro del clúster sin API.
            LOG.error("El worker no ha podido arrancar; se apaga", e);
            Hazelcast.shutdownAll();
            System.exit(1);
        }
    }

    private static void start() {
        WorkerConfig wc = WorkerConfig.load();
        if (System.getProperty("REPLICA_ID") == null) System.setProperty("REPLICA_ID", wc.workerId());
        LOG.info("Worker {} (diseño {}) en {}: uniéndose al clúster {} con {}", wc.workerId(), wc.design(),
                wc.publicUrl(), wc.clusterName(), wc.hzMembers());

        HazelcastInstance hz = ClusterNode.start(wc);
        Tokenizer tokenizer = Tokenizer.standard();
        TaskStore tasks = new TaskStore(hz);
        DocumentStore documents = new DocumentStore(hz, wc.dataDir());
        IndexBackend backend = wc.replicatedIndex()
                ? new ReplicatedIndexBackend(hz, wc.workerId()) : new DistributedIndexBackend(hz, wc.workerId());
        IndexView view = wc.replicatedIndex() ? new LocalReplica(hz, wc) : new DistributedView(hz, wc);
        IngestRunner ingest = new IngestRunner(wc, tasks, documents);
        IndexRunner index = new IndexRunner(wc, tasks, documents, backend, tokenizer);
        SearchAudit audit = new SearchAudit();
        SearchEngine engine = new SearchEngine(view, tokenizer, wc.workerId());
        ServiceServer server = new ServiceServer("worker", wc.httpPort());

        AtomicReference<RoleManager> rolesRef = new AtomicReference<>();
        Registry registry = new Registry(hz, wc, () -> info(wc, hz, server, ingest, index,
                rolesRef.get() == null ? List.of() : rolesRef.get().roles()));
        RoleManager roles = new RoleManager(hz, wc, ingest, index, view, registry::beat);
        rolesRef.set(roles);

        ITopic<String> control = hz.getTopic(Names.CONTROL_TOPIC);
        control.addMessageListener(msg -> {
            if ("reset".equals(msg.getMessageObject())) {
                LOG.info("Reset del experimento: se vacían los datos locales de {}", wc.workerId());
                documents.clearLocal();
                view.reset();
            }
        });
        Runnable resetAll = () -> {
            for (String name : List.of(Names.TASKS, Names.DOCUMENTS, Names.MANIFEST, Names.SEGMENTS, Names.METADATA, Names.SEARCH_AUDIT)) {
                hz.getMap(name).clear();
            }
            hz.getMultiMap(Names.POSTINGS).clear();
            control.publish("reset");
        };

        WorkerApi api = new WorkerApi(wc, hz, tasks, documents, roles, view, engine, audit, registry, resetAll);
        server.start(api::register, () -> status(wc, hz, roles, ingest, index, view, api));
        roles.start();
        registry.start();

        IMap<String, SearchAudit.Stats> searchAudit = hz.getMap(Names.SEARCH_AUDIT);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "search-audit");
            t.setDaemon(true);
            return t;
        });
        timer.scheduleWithFixedDelay(() -> {
            try {
                searchAudit.set(wc.workerId(), audit.snapshot(wc.workerId(), wc.host()));
            } catch (RuntimeException ignored) {
                // se volverá a intentar en el siguiente ciclo
            }
        }, 2, 2, TimeUnit.SECONDS);

        // Al arrancar y después cada 30 s: si el clúster ha perdido libros que este nodo descargó
        // (por ejemplo, porque cayeron a la vez el dueño y la copia de seguridad), se vuelven a subir.
        timer.scheduleWithFixedDelay(() -> documents.reloadLocal(wc.workerId(), wc.host()), 0, 30, TimeUnit.SECONDS);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOG.info("Apagando {}", wc.workerId());
            registry.stop();
            ingest.shutdown();
            index.shutdown();
            view.stop();
            hz.shutdown();
        }, "shutdown"));
        LOG.info("Worker {} listo; roles {}", wc.workerId(), roles.roles());
    }

    private static WorkerInfo info(WorkerConfig wc, HazelcastInstance hz, ServiceServer server,
                                   IngestRunner ingest, IndexRunner index, List<String> roles) {
        WorkerInfo w = new WorkerInfo();
        w.workerId = wc.workerId();
        w.host = wc.host();
        w.url = wc.publicUrl();
        w.design = wc.design();
        w.roles = List.copyOf(roles);
        w.pid = ProcessHandle.current().pid();
        w.startedAt = ProcessHandle.current().info().startInstant().map(i -> i.toEpochMilli()).orElse(0L);
        w.memberAddress = hz.getCluster().getLocalMember().getAddress().toString();
        w.httpThreads = server.threads();
        w.ingestThreads = ingest.threads();
        w.indexThreads = index.threads();
        return w;
    }

    private static Map<String, Object> status(WorkerConfig wc, HazelcastInstance hz, RoleManager roles,
                                              IngestRunner ingest, IndexRunner index, IndexView view, WorkerApi api) {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("worker_id", wc.workerId());
        s.put("host", wc.host());
        s.put("design", wc.design());
        s.put("roles", roles.roles());
        s.put("member_address", hz.getCluster().getLocalMember().getAddress().toString());
        s.put("cluster_members", hz.getCluster().getMembers().size());
        s.put("source", ingest.sourceDescription());
        s.put("ingest", ingest.stats());
        s.put("index", index.stats());
        s.put("search", view.stats());
        s.put("local_data", api.localData());
        Runtime rt = Runtime.getRuntime();
        s.put("heap_max_MB", rt.maxMemory() / (1024 * 1024));
        return s;
    }
}
