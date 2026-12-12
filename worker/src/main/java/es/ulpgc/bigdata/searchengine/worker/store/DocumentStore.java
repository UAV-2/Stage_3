package es.ulpgc.bigdata.searchengine.worker.store;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.projection.Projections;
import es.ulpgc.bigdata.searchengine.common.GutenbergText;
import es.ulpgc.bigdata.searchengine.worker.cluster.Names;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Datalake distribuido: el mapa "documents" de Hazelcast (repartido entre los nodos, con
 * DOC_BACKUPS copias de seguridad) más una copia en el disco local del nodo que descargó el
 * libro (DATA_DIR/documents/&lt;id&gt;.txt).
 *
 * - El mapa es lo que usan los indexadores de cualquier máquina.
 * - La copia local hace que los libros sobrevivan aunque se caiga todo el clúster: al
 *   arrancar, cada worker vuelve a subir al mapa los libros que tiene en disco y faltan.
 */
public final class DocumentStore {
    private static final Logger LOG = LoggerFactory.getLogger(DocumentStore.class);

    private final IMap<Integer, Document> documents;
    private final Path localDir;

    public DocumentStore(HazelcastInstance hz, Path dataDir) {
        this.documents = hz.getMap(Names.DOCUMENTS);
        this.localDir = dataDir.resolve("documents");
    }

    /** Separa header y body; vacío si el texto no tiene las marcas START/END de Gutenberg. */
    public static Optional<Document> parse(int bookId, byte[] raw, String workerId, String host) {
        return GutenbergText.split(raw).map(parts -> {
            Document d = new Document();
            d.bookId = bookId;
            d.header = parts.header();
            d.body = parts.body();
            d.sha256 = sha256(raw);
            d.bytes = raw.length;
            d.ingestedBy = workerId;
            d.ingestedHost = host;
            d.ingestedAt = System.currentTimeMillis();
            return d;
        });
    }

    /** Guarda el libro: primero en disco local y después en el mapa compartido. */
    public void put(Document d, byte[] raw) {
        try {
            Files.createDirectories(localDir);
            Path tmp = localDir.resolve(d.bookId + ".txt.tmp");
            Files.write(tmp, raw);
            Files.move(tmp, localDir.resolve(d.bookId + ".txt"), StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException("No se pudo guardar el libro " + d.bookId + " en disco", e);
        }
        documents.set(d.bookId, d);
    }

    public Document get(int bookId) {
        return documents.get(bookId);
    }

    public boolean contains(int bookId) {
        return documents.containsKey(bookId);
    }

    public int size() {
        return documents.size();
    }

    /** bookId -> sha256 de todos los libros del clúster (sin transferir los textos). */
    public Map<Integer, String> checksums() {
        Map<Integer, String> out = new TreeMap<>();
        for (Object[] row : documents.project(Projections.<Map.Entry<Integer, Document>>multiAttribute("bookId", "sha256"))) {
            out.put((Integer) row[0], (String) row[1]);
        }
        return out;
    }

    /** Vuelve a subir al mapa los libros guardados en este disco que falten. Devuelve cuántos. */
    public int reloadLocal(String workerId, String host) {
        if (!Files.isDirectory(localDir)) return 0;
        int restored = 0;
        try (Stream<Path> files = Files.list(localDir)) {
            for (Path p : (Iterable<Path>) files::iterator) {
                String name = p.getFileName().toString();
                if (!name.endsWith(".txt")) continue;
                int id = Integer.parseInt(name.substring(0, name.length() - 4));
                if (documents.containsKey(id)) continue;
                byte[] raw = Files.readAllBytes(p);
                Optional<Document> d = parse(id, raw, workerId, host);
                if (d.isPresent() && documents.putIfAbsent(id, d.get()) == null) restored++;
            }
        } catch (IOException | RuntimeException e) {
            LOG.warn("No se pudieron recargar los libros locales: {}", e.toString());
        }
        if (restored > 0) LOG.info("Recuperados {} libros desde {}", restored, localDir);
        return restored;
    }

    /** Borra la copia local (se usa al reiniciar un experimento). */
    public void clearLocal() {
        if (!Files.isDirectory(localDir)) return;
        try (Stream<Path> files = Files.list(localDir)) {
            for (Path p : (Iterable<Path>) files::iterator) Files.deleteIfExists(p);
        } catch (IOException e) {
            LOG.warn("No se pudo vaciar {}: {}", localDir, e.toString());
        }
    }

    public void clear() {
        documents.clear();
    }

    public static String sha256(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
