package es.ulpgc.bigdata.searchengine.common.cluster;

import java.io.Serializable;
import java.util.List;

/**
 * Entrada del registro de workers (mapa "workers"). El gateway la usa para descubrir las
 * instancias de búsqueda; la entrada caduca si el worker deja de enviar latidos.
 * Los campos son públicos para que Hazelcast pueda filtrar por ellos.
 */
public final class WorkerInfo implements Serializable {
    public String workerId;
    public String host;
    public String url;
    public String design;
    public List<String> roles;
    public long pid;
    public long startedAt;
    public long heartbeatAt;
    public String memberAddress;
    public int httpThreads;
    public int ingestThreads;
    public int indexThreads;

    public boolean hasRole(String role) {
        return roles != null && roles.contains(role);
    }
}
