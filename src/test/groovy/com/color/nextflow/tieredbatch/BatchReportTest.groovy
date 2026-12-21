package com.color.nextflow.tieredbatch

import groovy.json.JsonSlurper
import java.nio.file.Files
import spock.lang.Specification
import spock.lang.TempDir

class BatchReportTest extends Specification {
    @TempDir java.nio.file.Path directory

    def 'retry counters distinguish interruptions, spot resubmissions and distinct hosts'() {
        given:
        def report = new BatchReport(directory, 'session')
        for (int attempt = 1; attempt <= 4; attempt++) {
            report.record([taskKey: 'task:1', jobId: "job${attempt}", backendAttempt: 1, attempt: attempt,
                market: attempt == 4 ? 'ON_DEMAND' : 'SPOT', instanceId: attempt == 4 ? 'i-demand' : 'i-spot',
                failure: attempt == 4 ? null : 'INTERRUPTION', fallback: attempt == 4,
                estimatedCostUsd: 0.1G])
        }
        // Polling updates the same attempt, rather than charging it twice.
        report.record([jobId: 'job4', backendAttempt: 1, status: 'SUCCEEDED'])

        when:
        def summary = report.summary(true)

        then:
        summary.attempts == 4
        summary.spotInterruptions == 3
        summary.spotRetries == 2
        summary.onDemandFallbacks == 1
        summary.onDemandAttempts == 1
        summary.spotInstances == 1
        summary.onDemandInstances == 1
        summary.estimatedCostUsd == 0.4G
        summary.tasks['task:1'].estimatedCostUsd == 0.4G
        new JsonSlurper().parse(directory.resolve('tiered-batch-summary.json').toFile()).complete == false
        Files.readAllLines(directory.resolve('tiered-batch-attempts.jsonl')).size() == 5
    }

    def 'allocated cost accounts for memory and never charges a small task the whole instance'() {
        expect:
        BatchReport.estimate([startedAt: 1000L, stoppedAt: 3601000L, hourlyRateUsd: 1G,
            vcpus: cpus, memoryMiB: memory, hostVcpus: 8, hostMemoryMiB: 32768]) == expected

        where:
        cpus | memory | expected
        1    | 1024   | 0.078125G
        1    | 16384  | 0.3125G
        8    | 32768  | 1G
    }

    def 'complementary CPU and memory reservations sum to one shared host cost'() {
        given:
        def common = [startedAt: 1000L, stoppedAt: 3601000L, hourlyRateUsd: 1G, hostVcpus: 8, hostMemoryMiB: 32768]
        expect:
        BatchReport.estimate(common + [vcpus: 7, memoryMiB: 4096]) +
            BatchReport.estimate(common + [vcpus: 1, memoryMiB: 28672]) == 1G
    }

    def 'unknown rates and unfinished jobs remain unpriced'() {
        given:
        def report = new BatchReport(directory, 'session')
        report.record([jobId: 'j1', backendAttempt: 1, taskKey: 'task:1', attempt: 1, market: 'UNKNOWN'])

        expect:
        report.summary(false).estimatedCostUsd == null
        report.summary(false).pricedAttempts == 0
        report.summary(false).unidentifiedAttempts == 1
        BatchReport.estimate([startedAt: 1000L]) == null
        new BatchReport(directory, 'resumed-session').summary(true).attempts == 0
    }

    def 'events retain prior evidence and never bill task-only decisions'() {
        given:
        def report = new BatchReport(directory, 'session')
        def attempt = [jobId: 'job', backendAttempt: 1, taskKey: 'flow:process:1', attempt: 1, market: 'SPOT']

        when:
        report.record([eventType: 'decision', retryDecision: 'TERMINATE', reason: 'SUBMISSION_ERROR'])
        report.record(attempt + [status: 'FAILED', failure: 'INFRASTRUCTURE', retryDecision: 'RETRY', allocatedMemoryMiB: 2048])
        report.record(attempt + [status: 'RUNNING', failure: 'ORDINARY', allocatedMemoryMiB: null])
        def events = Files.readAllLines(directory.resolve('tiered-batch-attempts.jsonl')).collect { new JsonSlurper().parseText(it) }

        then:
        events*.sequence == [1, 2, 3]
        events.every { it.schemaVersion == 2 && it.launchId == report.launchId && it.observedAt }
        report.summary(true).attempts == 1
        report.attempts['job:1'].status == 'FAILED'
        report.attempts['job:1'].failure == 'INFRASTRUCTURE'
        report.attempts['job:1'].allocatedMemoryMiB == 2048
    }

    def 'workflow interruption preserves queued attempts and restores the shutdown thread interrupt'() {
        given:
        def report = new BatchReport(directory, 'session')
        def timeline = new AttemptTimeline(null, report)
        def worker = AttemptTimeline.pool('test', 1)
        worker.execute({
            timeline.emit([eventType: 'lifecycle', taskKey: 'task:1', attempt: 1,
                           jobId: 'job', backendAttempt: 1, market: 'SPOT'])
        } as Runnable)

        when:
        Thread.currentThread().interrupt()
        timeline.finish(null, timeline.drain(worker, 1), 0)
        boolean restored = Thread.interrupted()

        then:
        restored
        def summary = new JsonSlurper().parse(directory.resolve('tiered-batch-summary.json').toFile())
        summary.complete
        summary.attempts == 1
        Files.readAllLines(directory.resolve('tiered-batch-attempts.jsonl')).collect {
            new JsonSlurper().parseText(it).eventType
        } == ['lifecycle', 'finalization']

        cleanup:
        Thread.interrupted()
    }
}
