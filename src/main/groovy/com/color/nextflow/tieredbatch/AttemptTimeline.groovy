package com.color.nextflow.tieredbatch

import groovy.util.logging.Slf4j
import nextflow.Session
import java.time.Instant
import java.util.concurrent.*
import java.util.concurrent.atomic.AtomicInteger

/** Session-local, nonblocking reporting. No AWS calls on the ledger writer. */
@Slf4j
class AttemptTimeline {
    private static final Map<Session, AttemptTimeline> active = Collections.synchronizedMap(new WeakHashMap<>())
    private final BatchReport report
    private final AtomicInteger dropped = new AtomicInteger()
    private final ThreadPoolExecutor writer = pool('ledger', 8192)

    static ThreadPoolExecutor pool(String name, int capacity) {
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<Runnable>(capacity),
            { Runnable action -> new Thread(action, "tiered-batch-${name}").tap { daemon = true } } as ThreadFactory)
    }

    AttemptTimeline(Session session, BatchReport report) {
        this.report = report
        active[session] = this
    }

    static void publish(Session session, Closure<Map> payload) {
        def timeline = active[session]
        try {
            if (timeline) timeline.emit(payload.call())
        }
        catch (Exception error) {
            timeline?.dropped?.incrementAndGet()
            log.warn "Attempt event unavailable: ${error.class.simpleName}"
        }
    }

    void emit(Map event) {
        def snapshot = event + [observedAt: Instant.now().toString()]
        try {
            writer.execute({
                try { report.record(snapshot) }
                catch (Exception error) {
                    dropped.incrementAndGet()
                    log.warn "Attempt event write failed: ${error.class.simpleName}"
                }
            } as Runnable)
        }
        catch (RejectedExecutionException ignored) { dropped.incrementAndGet() }
    }

    // Nextflow may interrupt the shutdown thread when a workflow fails. Defer
    // propagation until both queues have drained and the final files are closed.
    private boolean interrupted

    boolean drain(ExecutorService pool, int seconds) {
        pool.shutdown()
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds)
        while (!pool.isTerminated()) {
            long remaining = deadline - System.nanoTime()
            if (remaining <= 0) return false
            try {
                return pool.awaitTermination(remaining, TimeUnit.NANOSECONDS)
            }
            catch (InterruptedException ignored) { interrupted = true }
        }
        return true
    }

    void finish(Session session, boolean drained, int missing) {
        active.remove(session)
        try {
            if (!drain(writer, 10)) {
                log.warn 'Attempt ledger incomplete at shutdown'
                return
            }
            if (Thread.interrupted()) interrupted = true
            boolean complete = drained && dropped.get() == 0 && !missing
            report.record([eventType: 'finalization', enrichmentDrained: drained, incompleteLookups: missing,
                           droppedEvents: dropped.get(), complete: complete])
            report.writeSummary(complete)
        }
        catch (Exception error) { log.warn "Unable to finalize AWS Batch reporting: ${error.class.simpleName}" }
        finally {
            if (interrupted) Thread.currentThread().interrupt()
        }
    }
}
