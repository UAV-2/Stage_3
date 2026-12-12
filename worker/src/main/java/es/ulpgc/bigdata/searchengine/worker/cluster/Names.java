package es.ulpgc.bigdata.searchengine.worker.cluster;

/**
 * Nombres de las estructuras compartidas en Hazelcast. Todos los workers y el gateway usan
 * estos mismos nombres; el contrato de cada una está en docs/architecture.md.
 */
public final class Names {
    private Names() {}

    /** workerId -> WorkerInfo. Registro de workers vivos (caduca si deja de latir). */
    public static final String WORKERS = "workers";
    /** workerId -> "ingest,index,search". Roles asignados a cada worker. */
    public static final String ASSIGNMENTS = "assignments";
    /** taskId -> Task. Cola de trabajo con reservas (ingest-N, index-N). */
    public static final String TASKS = "tasks";
    /** bookId -> Document. Libros descargados (header + body), con copia de seguridad. */
    public static final String DOCUMENTS = "documents";
    /** "current" -> Manifest. Versión publicada del índice: qué libros se pueden buscar. */
    public static final String MANIFEST = "manifest";
    public static final String MANIFEST_KEY = "current";
    /** Diseño A: segmentId -> bytes del segmento (postings + metadatos de sus libros). */
    public static final String SEGMENTS = "segments";
    /** Diseño B: término -> postings (bookId, tf) codificados en un long. */
    public static final String POSTINGS = "postings";
    /** Diseño B: bookId -> BookMetadata. */
    public static final String METADATA = "metadata";
    /** workerId -> SearchStats. Búsquedas atendidas por cada worker (para la matriz nodo x tarea). */
    public static final String SEARCH_AUDIT = "search-audit";
    /** Avisos a todos los workers (por ahora, "reset" entre experimentos). */
    public static final String CONTROL_TOPIC = "control";
}
