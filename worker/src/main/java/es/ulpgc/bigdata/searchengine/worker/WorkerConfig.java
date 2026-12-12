package es.ulpgc.bigdata.searchengine.worker;

import es.ulpgc.bigdata.searchengine.common.Config;

import java.net.InetAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;

/**
 * Configuración de un worker, toda por variables de entorno (o -Dclave=valor). El mismo jar
 * sirve para cualquier nodo y cualquier rol: lo que cambia entre nodos es esta configuración.
 *
 * Identidad y red:
 *   WORKER_ID          nombre del worker (por defecto &lt;host&gt;-&lt;PORT&gt;)
 *   HOST               nombre o IP con la que los demás llegan a este nodo (por defecto, el hostname)
 *   PORT               puerto HTTP de la API interna (8081)
 *   PUBLIC_URL         URL que se anuncia en el registro (por defecto http://HOST:PORT)
 *
 * Clúster (Hazelcast):
 *   DESIGN             A (copias locales completas del índice) o B (índice distribuido en memoria)
 *   CLUSTER_NAME       nombre del clúster (por defecto stage3-a / stage3-b, así no se mezclan)
 *   HZ_PORT            puerto de Hazelcast (5701; si está ocupado prueba los siguientes)
 *   HZ_MEMBERS         lista de nodos para unirse, separados por comas (ip o ip:puerto)
 *   HZ_PUBLIC_ADDRESS  ip:puerto que se anuncia a los demás (útil si el nodo tiene varias redes)
 *   HZ_INTERFACE       interfaz de red a usar, por ejemplo 192.168.1.*
 *   DOC_BACKUPS, INDEX_BACKUPS (1) y TASK_BACKUPS (2): copias de seguridad de cada dato
 *
 * Trabajo:
 *   ROLES              roles iniciales: ingest,index,search (se pueden cambiar en caliente)
 *   SOURCE             gutenberg | local:&lt;carpeta&gt; | URL con {id}
 *   SOURCE_DELAY_MS    espera mínima entre descargas de Gutenberg en este proceso (1000)
 *   INGEST_THREADS, INDEX_THREADS   hilos de cada rol (2 y 2)
 *   LEASE_MS           duración de la reserva de una tarea; si el worker muere, otro la
 *                      recoge al caducar (30000)
 *   MAX_ATTEMPTS       intentos de una tarea antes de marcarla FAILED (5)
 *   PUBLISH_BATCH, PUBLISH_INTERVAL_MS   tamaño e intervalo de las publicaciones (25, 2000)
 *   REFRESH_MS         cada cuánto la búsqueda comprueba si hay una versión nueva (500)
 *   MAX_LAG_MS         retraso máximo frente a la versión publicada para seguir "ready" (10000)
 *   MAX_STALE_MS       tiempo máximo sin poder hablar con el clúster para seguir "ready" (30000)
 *   DATA_DIR           datos locales del nodo (data/&lt;WORKER_ID&gt;)
 */
public record WorkerConfig(String workerId, String host, int httpPort, String publicUrl,
                           String design, String clusterName, int hzPort, List<String> hzMembers,
                           String hzPublicAddress, String hzInterface,
                           int docBackups, int indexBackups, int taskBackups,
                           String roles, String source, int sourceDelayMs,
                           int ingestThreads, int indexThreads, long leaseMs, int maxAttempts,
                           int publishBatch, long publishIntervalMs, long refreshMs,
                           long maxLagMs, long maxStaleMs, long pollMs, Path dataDir) {

    public static WorkerConfig load() {
        int port = Config.integer("PORT", 8081);
        String host = Config.str("HOST", hostname());
        String id = Config.str("WORKER_ID", host + "-" + port);
        String design = Config.str("DESIGN", "A").toUpperCase(Locale.ROOT);
        if (!design.equals("A") && !design.equals("B")) throw new IllegalArgumentException("DESIGN debe ser A o B");
        return new WorkerConfig(
                id, host, port, Config.str("PUBLIC_URL", "http://" + host + ":" + port),
                design, Config.str("CLUSTER_NAME", "stage3-" + design.toLowerCase(Locale.ROOT)),
                Config.integer("HZ_PORT", 5701), Config.list("HZ_MEMBERS", "127.0.0.1"),
                Config.str("HZ_PUBLIC_ADDRESS", null), Config.str("HZ_INTERFACE", null),
                Config.integer("DOC_BACKUPS", 1), Config.integer("INDEX_BACKUPS", 1), Config.integer("TASK_BACKUPS", 2),
                Config.str("ROLES", "ingest,index,search"), Config.str("SOURCE", "gutenberg"),
                Config.integer("SOURCE_DELAY_MS", 1000),
                Config.integer("INGEST_THREADS", 2), Config.integer("INDEX_THREADS", 2),
                Config.integer("LEASE_MS", 30_000), Config.integer("MAX_ATTEMPTS", 5),
                Config.integer("PUBLISH_BATCH", 25), Config.integer("PUBLISH_INTERVAL_MS", 2000),
                Config.integer("REFRESH_MS", 500), Config.integer("MAX_LAG_MS", 10_000),
                Config.integer("MAX_STALE_MS", 30_000), Config.integer("POLL_MS", 200),
                Config.path("DATA_DIR", "data/" + id));
    }

    public boolean replicatedIndex() {
        return design.equals("A");
    }

    private static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "localhost";
        }
    }
}
