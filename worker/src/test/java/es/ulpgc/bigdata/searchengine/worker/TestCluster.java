package es.ulpgc.bigdata.searchengine.worker;

import com.hazelcast.core.HazelcastInstance;
import es.ulpgc.bigdata.searchengine.worker.cluster.ClusterNode;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Clúster de Hazelcast de varios miembros dentro de la JVM de los tests (puertos 5901..). */
public final class TestCluster implements AutoCloseable {
    private final List<HazelcastInstance> members = new ArrayList<>();
    private final List<WorkerConfig> configs = new ArrayList<>();

    public TestCluster(String design, int n, Path dataDir) {
        String cluster = "test-" + UUID.randomUUID().toString().substring(0, 8);
        int base = 5901 + (int) (Math.random() * 50) * 4;
        List<String> addrs = new ArrayList<>();
        for (int i = 0; i < n; i++) addrs.add("127.0.0.1:" + (base + i));
        for (int i = 0; i < n; i++) {
            WorkerConfig wc = config(design, cluster, "t" + (i + 1), base + i, addrs, dataDir.resolve("t" + (i + 1)));
            configs.add(wc);
            members.add(ClusterNode.start(wc));
        }
    }

    public static WorkerConfig config(String design, String cluster, String id, int hzPort, List<String> members, Path dataDir) {
        return new WorkerConfig(id, "127.0.0.1", 0, "http://127.0.0.1:0", design, cluster, hzPort, members, null,
                "127.0.0.1", 1, 1, 1, "ingest,index,search", "local:" + dataDir, 0, 1, 1, 30_000, 5,
                25, 200, 100, 10_000, 30_000, 50, dataDir);
    }

    public HazelcastInstance member(int i) {
        return members.get(i);
    }

    public WorkerConfig config(int i) {
        return configs.get(i);
    }

    @Override
    public void close() {
        for (HazelcastInstance hz : members) hz.shutdown();
    }
}
