package es.ulpgc.bigdata.searchengine.worker.roles;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Un rol que trabaja sacando tareas de la cola compartida con varios hilos.
 *
 * Los hilos existen siempre, pero solo trabajan mientras el rol está activo. Activar o
 * desactivar un rol (por asignación, sin reiniciar el proceso) es cambiar un flag: así un
 * worker puede pasar de indexar a buscar con el mismo software.
 */
public abstract class RoleRunner {
    private static final Logger LOG = LoggerFactory.getLogger(RoleRunner.class);

    protected final String name;
    private final int threads;
    private final long pollMs;
    private final List<Thread> pool = new ArrayList<>();
    private volatile boolean active;
    private volatile boolean shutdown;
    protected final AtomicLong done = new AtomicLong();
    protected final AtomicLong errors = new AtomicLong();

    protected RoleRunner(String name, int threads, long pollMs) {
        this.name = name;
        this.threads = threads;
        this.pollMs = pollMs;
    }

    /** Hace una unidad de trabajo. Devuelve false si no había nada que hacer. */
    protected abstract boolean step() throws Exception;

    public synchronized void start() {
        if (!pool.isEmpty()) return;
        for (int i = 0; i < threads; i++) {
            Thread t = new Thread(this::loop, name + "-" + i);
            t.setDaemon(true);
            pool.add(t);
            t.start();
        }
    }

    private void loop() {
        while (!shutdown) {
            boolean worked = false;
            if (active) {
                try {
                    worked = step();
                } catch (Exception e) {
                    errors.incrementAndGet();
                    LOG.warn("{}: {}", name, e.toString());
                } catch (Error e) {
                    LOG.error("{}: error grave", name, e);
                }
            }
            if (!worked) sleep(pollMs);
        }
    }

    public void setActive(boolean on) {
        if (on != active) LOG.info("Rol {} {}", name, on ? "activado" : "desactivado");
        active = on;
    }

    public boolean active() {
        return active;
    }

    public int threads() {
        return threads;
    }

    public void shutdown() {
        shutdown = true;
        for (Thread t : pool) t.interrupt();
    }

    public Map<String, Object> stats() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("active", active);
        s.put("threads", threads);
        s.put("tasks_done", done.get());
        s.put("errors", errors.get());
        return s;
    }

    protected static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
