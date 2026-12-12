package es.ulpgc.bigdata.searchengine.worker.cluster;

import com.hazelcast.config.Config;
import com.hazelcast.config.IndexConfig;
import com.hazelcast.config.IndexType;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.MultiMapConfig;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import es.ulpgc.bigdata.searchengine.worker.WorkerConfig;

/**
 * Arranca el miembro de Hazelcast embebido en el worker.
 *
 * Todos los workers del mismo diseño forman un clúster (CLUSTER_NAME). Se unen por TCP/IP con
 * la lista HZ_MEMBERS: en el laboratorio no se puede contar con multicast. Hazelcast reparte
 * cada mapa en 271 particiones entre los miembros y guarda de cada partición el número de
 * copias de seguridad indicado (en otro miembro distinto), así que perder un nodo no pierde
 * datos mientras quede la copia.
 */
public final class ClusterNode {
    private ClusterNode() {}

    /**
     * Una IP sin puerto se prueba en 5701-5703. Sin esto Hazelcast usa el puerto del propio
     * miembro como base, y un segundo worker en el mismo ordenador (HZ_PORT=5702) no
     * encontraría al que escucha en 5701.
     */
    static java.util.List<String> withPorts(java.util.List<String> members) {
        java.util.List<String> out = new java.util.ArrayList<>();
        for (String m : members) {
            if (m.contains(":")) out.add(m);
            else for (int p = 5701; p <= 5703; p++) out.add(m + ":" + p);
        }
        return out;
    }

    public static HazelcastInstance start(WorkerConfig wc) {
        Config cfg = new Config();
        cfg.setClusterName(wc.clusterName());
        cfg.setInstanceName(wc.workerId());
        cfg.setProperty("hazelcast.logging.type", "slf4j");
        cfg.setProperty("hazelcast.phone.home.enabled", "false");
        // Detectar antes a un miembro caído (por defecto tarda 60 s): latido cada 1 s y
        // se le da por muerto si no responde en 10 s.
        cfg.setProperty("hazelcast.heartbeat.interval.seconds", "1");
        cfg.setProperty("hazelcast.max.no.heartbeat.seconds", "10");
        cfg.getMemberAttributeConfig().setAttribute("workerId", wc.workerId());
        cfg.getMemberAttributeConfig().setAttribute("httpUrl", wc.publicUrl());

        NetworkConfig net = cfg.getNetworkConfig();
        net.setPort(wc.hzPort()).setPortAutoIncrement(true);
        if (wc.hzPublicAddress() != null) net.setPublicAddress(wc.hzPublicAddress());
        if (wc.hzInterface() != null) {
            net.getInterfaces().setEnabled(true).addInterface(wc.hzInterface());
        }
        JoinConfig join = net.getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true).setMembers(withPorts(wc.hzMembers()));

        // Datos con copia de seguridad configurable.
        cfg.addMapConfig(new MapConfig(Names.DOCUMENTS).setBackupCount(wc.docBackups()));
        cfg.addMapConfig(new MapConfig(Names.METADATA).setBackupCount(wc.indexBackups()));
        cfg.addMapConfig(new MapConfig(Names.SEGMENTS).setBackupCount(wc.indexBackups()));
        cfg.addMultiMapConfig(new MultiMapConfig(Names.POSTINGS).setBackupCount(wc.indexBackups())
                .setValueCollectionType(MultiMapConfig.ValueCollectionType.SET));
        // Estado de coordinación: dos copias, porque sin él no se sabe qué está hecho.
        cfg.addMapConfig(new MapConfig(Names.MANIFEST).setBackupCount(Math.max(2, wc.indexBackups())));
        cfg.addMapConfig(new MapConfig(Names.ASSIGNMENTS).setBackupCount(2));
        cfg.addMapConfig(new MapConfig(Names.TASKS).setBackupCount(Math.max(wc.taskBackups(), 1))
                .addIndexConfig(new IndexConfig(IndexType.HASH, "type"))
                .addIndexConfig(new IndexConfig(IndexType.HASH, "state")));
        cfg.addMapConfig(new MapConfig(Names.WORKERS).setBackupCount(1));
        cfg.addMapConfig(new MapConfig(Names.SEARCH_AUDIT).setBackupCount(1));
        return Hazelcast.newHazelcastInstance(cfg);
    }
}
