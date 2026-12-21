package com.color.nextflow.tieredbatch

import groovy.util.logging.Slf4j
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration
import software.amazon.awssdk.services.batch.model.ContainerDetail
import java.util.concurrent.TimeUnit
import nextflow.Session
import nextflow.cloud.aws.batch.AwsBatchTaskHandler
import nextflow.processor.TaskHandler
import nextflow.trace.TraceObserver
import nextflow.trace.TraceRecord
import software.amazon.awssdk.services.batch.model.DescribeJobsRequest

@Slf4j
class BatchReportingObserver implements TraceObserver {
    private final Session session
    private final BatchReport report
    private final worker = AttemptTimeline.pool('enrichment', 1024)
    private final AtomicInteger missing = new AtomicInteger()
    private final AttemptTimeline timeline
    private BatchMetadataResolver resolver
    private final Closure<Map> metadataProvider

    BatchReportingObserver(Session session, Closure<Map> metadataProvider = null) {
        this.metadataProvider = metadataProvider
        this.session = session
        report = new BatchReport(Path.of('.').toAbsolutePath(), session.uniqueId.toString())
        // Never mix resumed/cached results with the compute spent during this launch.
        java.nio.file.Files.deleteIfExists(Path.of('tiered-batch-attempts.jsonl'))
        java.nio.file.Files.deleteIfExists(Path.of('tiered-batch-summary.json'))
        timeline = new AttemptTimeline(session, report)
    }

    @Override void onFlowCreate(Session session) {
        report.runName = session.runName
        timeline.emit([eventType: 'launch'])
    }

    static Map allocation(ContainerDetail container) {
        if (!container) return [:]
        def requirements = container.resourceRequirements().collectEntries { [(it.typeAsString()): it.value()] }
        return [allocatedVcpus: requirements.VCPU?.toBigDecimal() ?: container.vcpus(),
                allocatedMemoryMiB: requirements.MEMORY?.toLong() ?: container.memory()]
    }

    private void capture(TaskHandler handler, TraceRecord trace, boolean finished, boolean submitted = false) {
        try { observe(handler, trace, finished, submitted) }
        catch (Exception error) {
            missing.incrementAndGet()
            log.warn "Attempt observation unavailable: ${error.class.simpleName}"
        }
    }

    private void observe(TaskHandler handler, TraceRecord trace, boolean finished, boolean submitted) {
        if (worker.isShutdown() || !(handler instanceof AwsBatchTaskHandler) || !trace?.get('native_id')) return
        def task = handler.task
        def executor = task.processor.executor
        Map base = [nextflowTaskId: task.id.toString(), jobId: trace.get('native_id').toString(), taskKey: "${task.processor.name}:${task.index}".toString(),
            attempt: task.config.attempt as int, backendAttempt: 1, queue: (trace.get('queue') ?: task.config.queue).toString(),
            region: executor.awsOptions.region, vcpus: task.config.cpus, memoryMiB: task.config.memory?.toMega(),
            requestedVcpus: task.config.cpus, requestedMemoryMiB: task.config.memory?.toMega(),
            failure: handler instanceof TieredBatchTaskHandler ? handler.reportedFailure?.toString() : null,
            fallback: handler instanceof TieredBatchTaskHandler && handler.reportedTier == TieredRetryPolicy.Tier.ON_DEMAND,
            market: handler instanceof TieredBatchTaskHandler ? handler.reportedTier.toString() :
                (session.config.navigate('tieredAwsBatch.queueMappings') as Map ?: [:]).containsKey(task.config.queue.toString()) ? 'SPOT' : 'UNKNOWN']
        def cachedJob = handler instanceof TieredBatchTaskHandler ? handler.reportedJob : null
        def lifecycle = base + [eventType: 'lifecycle', phase: finished ? 'COMPLETE' : submitted ? 'SUBMITTED' : 'STARTED',
            nextflowStatus: trace.get('status'), exitStatus: finished && trace.get('exit') != Integer.MAX_VALUE ? trace.get('exit') : null, peakRssBytes: trace.get('peak_rss'),
            submitTimeMs: trace.get('submit'), startTimeMs: trace.get('start') ?: null, completeTimeMs: trace.get('complete')]
        if (cachedJob) lifecycle += allocation(cachedJob.container()) + [status: cachedJob.statusAsString()]
        timeline.emit(lifecycle)
        if (finished && cachedJob?.statusAsString() == 'SUCCEEDED' && lifecycle.nextflowStatus == 'FAILED' && !base.failure)
            timeline.emit(handler.validationDecision())
        if (submitted) return
        worker.submit {
            try {
                def limits = AwsRequestOverrideConfiguration.builder().apiCallTimeout(Duration.ofSeconds(5)).apiCallAttemptTimeout(Duration.ofSeconds(3)).build()
                def job = cachedJob ?: executor.client.describeJobs(DescribeJobsRequest.builder().jobs(base.jobId as String).overrideConfiguration(limits).build()).jobs().find()
                if (!job) {
                    missing.incrementAndGet()
                    return
                }
                def allocated = allocation(job.container())
                if (!metadataProvider && !resolver && (job.container()?.containerInstanceArn() || job.attempts().any { it.container()?.containerInstanceArn() })) resolver = new BatchMetadataResolver(session.config.aws as Map ?: [:])
                def backend = job.attempts()
                def runs = backend ? new ArrayList(backend) : [null]
                if (backend && job.statusAsString() == 'RUNNING' && job.container()?.taskArn() &&
                    !backend.any { it.container()?.taskArn() == job.container().taskArn() }) runs.add(null)
                runs.eachWithIndex { run, index ->
                    Map row = base + allocated + [eventType: 'enrichment', backendAttempt: index + 1,
                        status: index < runs.size() - 1 ? 'FAILED' : job.statusAsString(),
                        vcpus: allocated.allocatedVcpus ?: base.vcpus, memoryMiB: allocated.allocatedMemoryMiB ?: base.memoryMiB,
                        costModelVersion: 1,
                        startedAt: run?.startedAt() ?: job.startedAt(), stoppedAt: run?.stoppedAt() ?: job.stoppedAt(),
                        ecsTaskArn: run?.container()?.taskArn() ?: job.container()?.taskArn(),
                        containerInstanceArn: run?.container()?.containerInstanceArn() ?: job.container()?.containerInstanceArn()]
                    try {
                        if (metadataProvider) row.putAll(metadataProvider.call(row))
                        else if (resolver) row.putAll(resolver.resolve(row))
                    }
                    catch (RuntimeException error) { row.metadataError = error.class.simpleName }
                    if (run?.statusReason()?.startsWith('Host EC2') && row.market == 'SPOT')
                        row.failure = 'INTERRUPTION'
                    else if (!row.failure && (run?.container()?.exitCode() || row.status == 'FAILED'))
                        row.failure = BatchFailureClassifier.classify(job, row.market == 'SPOT').toString()
                    def hostReason = run?.statusReason() ?: job.statusReason() ?: ''
                    def identity = hostReason =~ /Host EC2 \(instance (i-[a-z0-9]+)\)/
                    if (!row.instanceId && identity.find()) row.instanceId = identity.group(1)
                    row.estimatedCostUsd = BatchReport.estimate(row)
                    timeline.emit(row)
                }
            }
            catch (Exception error) { missing.incrementAndGet(); log.warn "AWS Batch reporting incomplete: ${error.class.simpleName}" }
        }
    }

    @Override void onProcessSubmit(TaskHandler handler, TraceRecord trace) { capture(handler, trace, false, true) }
    @Override void onProcessStart(TaskHandler handler, TraceRecord trace) { capture(handler, trace, false) }
    @Override void onProcessComplete(TaskHandler handler, TraceRecord trace) { capture(handler, trace, true) }
    @Override void onProcessCached(TaskHandler handler, TraceRecord trace) {
        if (!trace || !handler?.task) return
        AttemptTimeline.publish(session) {
            [eventType: 'lifecycle', phase: 'CACHED', nextflowStatus: trace.get('status'),
             nextflowTaskId: handler.task.id.toString(), taskKey: "${handler.task.processor.name}:${handler.task.index}".toString()]
        }
    }

    @Override synchronized void onFlowComplete() {
        if (worker.isShutdown()) return
        worker.shutdown()
        boolean drained = false
        try { drained = worker.awaitTermination(30, TimeUnit.SECONDS) }
        catch (InterruptedException error) { Thread.currentThread().interrupt() }
        if (!drained) worker.shutdownNow()
        timeline.finish(session, drained, missing.get())
        if (drained) {
            try { resolver?.close() }
            catch (RuntimeException error) { log.debug 'Unable to close reporting clients', error }
        }
    }
}
