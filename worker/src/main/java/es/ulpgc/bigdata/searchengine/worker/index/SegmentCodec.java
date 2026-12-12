package es.ulpgc.bigdata.searchengine.worker.index;

import es.ulpgc.bigdata.searchengine.common.BookMetadata;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Formato de un segmento del diseño A: UN solo bloque binario comprimido con los postings y
 * los metadatos de sus libros. En el Stage 2 cada segmento era una carpeta con un fichero por
 * término (257.208 ficheros para 100 libros) y publicar era el cuello de botella; aquí un
 * segmento es un único fichero, fácil de copiar entre máquinas.
 *
 *   "SEG1" | nº libros | (metadatos de cada libro) | nº términos | (término, nº postings, (bookId, tf)*)*
 */
public final class SegmentCodec {
    private static final int MAGIC = 0x53454731; // "SEG1"

    private SegmentCodec() {}

    /** Postings de un término dentro de un segmento: dos arrays paralelos. */
    public record Postings(int[] ids, int[] tfs) {}

    /** Segmento ya cargado en memoria. */
    public record Segment(String id, Map<Integer, BookMetadata> metadata, Map<String, Postings> postings, long bytes) {}

    public static byte[] encode(Map<Integer, BookMetadata> metadata, Map<String, Map<Integer, Integer>> postings) {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(new GZIPOutputStream(buf, 1 << 16))) {
            out.writeInt(MAGIC);
            out.writeInt(metadata.size());
            for (BookMetadata m : metadata.values()) {
                out.writeInt(m.bookId());
                str(out, m.title());
                str(out, m.author());
                str(out, m.language());
                out.writeInt(m.year() == null ? -1 : m.year());
                str(out, m.yearSource());
                str(out, m.releaseDate());
            }
            Map<String, Map<Integer, Integer>> sorted = new TreeMap<>(postings);
            out.writeInt(sorted.size());
            for (Map.Entry<String, Map<Integer, Integer>> e : sorted.entrySet()) {
                out.writeUTF(e.getKey());
                out.writeInt(e.getValue().size());
                for (Map.Entry<Integer, Integer> p : e.getValue().entrySet()) {
                    out.writeInt(p.getKey());
                    out.writeInt(p.getValue());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return buf.toByteArray();
    }

    public static Segment decode(String id, byte[] bytes) {
        try (DataInputStream in = new DataInputStream(new GZIPInputStream(new ByteArrayInputStream(bytes), 1 << 16))) {
            if (in.readInt() != MAGIC) throw new IOException("El segmento " + id + " no tiene formato SEG1");
            int nMeta = in.readInt();
            Map<Integer, BookMetadata> metadata = new HashMap<>(nMeta * 2);
            for (int i = 0; i < nMeta; i++) {
                int bookId = in.readInt();
                String title = str(in), author = str(in), language = str(in);
                int year = in.readInt();
                String yearSource = str(in), releaseDate = str(in);
                metadata.put(bookId, new BookMetadata(bookId, title, author, language,
                        year < 0 ? null : year, yearSource, releaseDate, null));
            }
            int nTerms = in.readInt();
            Map<String, Postings> postings = new HashMap<>(nTerms * 2);
            for (int i = 0; i < nTerms; i++) {
                String term = in.readUTF();
                int k = in.readInt();
                int[] ids = new int[k], tfs = new int[k];
                for (int j = 0; j < k; j++) {
                    ids[j] = in.readInt();
                    tfs[j] = in.readInt();
                }
                postings.put(term, new Postings(ids, tfs));
            }
            return new Segment(id, metadata, postings, bytes.length);
        } catch (IOException e) {
            throw new UncheckedIOException("Segmento " + id + " corrupto", e);
        }
    }

    private static void str(DataOutputStream out, String s) throws IOException {
        out.writeBoolean(s != null);
        if (s != null) out.writeUTF(s.length() > 10_000 ? s.substring(0, 10_000) : s);
    }

    private static String str(DataInputStream in) throws IOException {
        return in.readBoolean() ? in.readUTF() : null;
    }
}
