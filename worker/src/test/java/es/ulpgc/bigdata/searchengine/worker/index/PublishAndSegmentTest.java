package es.ulpgc.bigdata.searchengine.worker.index;

import es.ulpgc.bigdata.searchengine.common.BookMetadata;
import org.junit.jupiter.api.Test;

import java.util.AbstractMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class PublishAndSegmentTest {

    @Test
    void publishingTwiceDoesNotDuplicateBooks() {
        Map.Entry<String, Manifest> e = new AbstractMap.SimpleEntry<>("current", null);
        PublishProcessor.Result r1 = new PublishProcessor(List.of(1, 2), "seg-a", "w1").process(e);
        assertEquals(1, r1.version());
        assertEquals(List.of(1, 2), r1.added());
        PublishProcessor.Result r2 = new PublishProcessor(List.of(2, 3), "seg-b", "w2").process(e);
        assertEquals(2, r2.version());
        assertEquals(List.of(3), r2.added());
        assertEquals(List.of(2), r2.skipped());
        PublishProcessor.Result r3 = new PublishProcessor(List.of(1, 3), "seg-c", "w3").process(e);
        assertEquals(2, r3.version(), "sin libros nuevos no cambia la versión");
        Manifest m = e.getValue();
        assertEquals("seg-a", m.books.get(2), "el libro sigue apuntando al segmento con el que se publicó");
        assertEquals(List.of("seg-a", "seg-b"), m.segments);
    }

    @Test
    void distributedPublicationMarksBooksWithTheirVersion() {
        Map.Entry<String, Manifest> e = new AbstractMap.SimpleEntry<>("current", null);
        new PublishProcessor(List.of(5), null, "w1").process(e);
        new PublishProcessor(List.of(6), null, "w2").process(e);
        assertEquals("v1", e.getValue().books.get(5));
        assertEquals("v2", e.getValue().books.get(6));
        assertEquals(List.of(), e.getValue().segments);
    }

    @Test
    void segmentRoundTrip() {
        BookMetadata meta = new BookMetadata(15, "Moby-Dick", "Herman Melville", "en", 1851, "original_publication", "July 1, 2001", null);
        byte[] bytes = SegmentCodec.encode(Map.of(15, meta), Map.of("whale", Map.of(15, 1200), "sea", Map.of(15, 450)));
        SegmentCodec.Segment s = SegmentCodec.decode("seg-x", bytes);
        assertEquals(meta.title(), s.metadata().get(15).title());
        assertEquals(1851, s.metadata().get(15).year());
        assertNull(s.metadata().get(15).bodyPath());
        assertArrayEquals(new int[]{15}, s.postings().get("whale").ids());
        assertArrayEquals(new int[]{1200}, s.postings().get("whale").tfs());
    }

    @Test
    void postingFitsInALong() {
        long p = DistributedIndexBackend.pack(123_456, 789);
        assertEquals(123_456, DistributedIndexBackend.bookOf(p));
        assertEquals(789, DistributedIndexBackend.tfOf(p));
    }
}
