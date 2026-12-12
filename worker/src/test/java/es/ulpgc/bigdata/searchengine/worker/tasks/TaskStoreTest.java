package es.ulpgc.bigdata.searchengine.worker.tasks;

import es.ulpgc.bigdata.searchengine.worker.TestCluster;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TaskStoreTest {
    @TempDir
    Path tmp;

    @Test
    void twoMembersNeverClaimTheSameTask() throws Exception {
        try (TestCluster c = new TestCluster("A", 2, tmp)) {
            TaskStore a = new TaskStore(c.member(0)), b = new TaskStore(c.member(1));
            for (int id = 1; id <= 40; id++) a.create(Task.INGEST, id);
            ConcurrentLinkedQueue<String> claimed = new ConcurrentLinkedQueue<>();
            CountDownLatch done = new CountDownLatch(4);
            for (int t = 0; t < 4; t++) {
                TaskStore store = t % 2 == 0 ? a : b;
                String worker = "w" + t;
                new Thread(() -> {
                    Optional<Task> task;
                    while ((task = store.claim(Task.INGEST, worker, "127.0.0.1", 30_000)).isPresent()) claimed.add(task.get().id);
                    done.countDown();
                }).start();
            }
            done.await();
            Set<String> unique = new HashSet<>(claimed);
            assertEquals(40, claimed.size(), "cada tarea se reserva exactamente una vez");
            assertEquals(40, unique.size());
        }
    }

    @Test
    void anotherWorkerTakesOverAfterTheLeaseExpires() throws Exception {
        try (TestCluster c = new TestCluster("A", 2, tmp)) {
            TaskStore a = new TaskStore(c.member(0)), b = new TaskStore(c.member(1));
            a.create(Task.INDEX, 7);
            Task first = a.claim(Task.INDEX, "dead", "10.0.0.1", 200).orElseThrow();
            assertFalse(b.claim(Task.INDEX, "alive", "10.0.0.2", 30_000).isPresent(), "la reserva sigue vigente");
            Thread.sleep(300);
            Task second = b.claim(Task.INDEX, "alive", "10.0.0.2", 30_000).orElseThrow();
            assertEquals(first.id, second.id);
            assertEquals(2, second.attempts);
            assertEquals("dead@10.0.0.1,alive@10.0.0.2", second.claimedBy);
            b.complete(second.id, "alive", "10.0.0.2", 10);
            Task done = a.get(second.id);
            assertEquals(Task.DONE, done.state);
            assertEquals("alive", done.doneBy);
        }
    }

    @Test
    void releaseRetriesUntilMaxAttemptsThenFails() throws Exception {
        try (TestCluster c = new TestCluster("A", 1, tmp)) {
            TaskStore s = new TaskStore(c.member(0));
            s.create(Task.INGEST, 1);
            for (int i = 0; i < 2; i++) {
                Task t = s.claim(Task.INGEST, "w", "h", 30_000).orElseThrow();
                s.release(t.id, "w", "red caída", true, 2);
            }
            Task t = s.get(Task.id(Task.INGEST, 1));
            assertEquals(Task.FAILED, t.state);
            assertTrue(s.list(Task.INGEST, Task.PENDING).isEmpty());
            assertEquals(List.of(t.id), s.list(null, Task.FAILED).stream().map(x -> x.id).toList());
        }
    }
}
