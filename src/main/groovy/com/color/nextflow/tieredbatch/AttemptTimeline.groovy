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

    void finish(Session session, boolean drained, int missing) {
        active.remove(session)
        writer.shutdown()
        try {
            if (!writer.awaitTermination(10, TimeUnit.SECONDS)) {
                log.warn 'Attempt ledger incomplete at shutdown'
                return
            }
            boolean complete = drained && dropped.get() == 0 && !missing
            report.record([eventType: 'finalization', enrichmentDrained: drained, incompleteLookups: missing,
                           droppedEvents: dropped.get(), complete: complete])
            report.writeSummary(complete)
        }
        catch (InterruptedException ignored) { Thread.currentThread().interrupt() }
        catch (Exception error) { log.warn "Unable to finalize AWS Batch reporting: ${error.class.simpleName}" }
    }
}
