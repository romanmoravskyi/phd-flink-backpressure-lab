package lab;

import java.net.BindException;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import lab.infra.BillStage;
import lab.infra.ControlSum;
import lab.infra.CsvFileSink;
import lab.infra.Delay;
import lab.infra.LevelControl;
import lab.infra.LocalFlink;
import lab.infra.MeterReading;
import lab.infra.MeterSource;
import lab.infra.MetricsPoller;
import lab.infra.Parameters;
import lab.infra.RunLog;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * The lab pipeline: source -> validate -> enrich -> format -> file. With billReadings greater than 0
 * the stage bill takes the place of format.
 * Run parameters are listed in lab.infra.Parameters and in README.md.
 */
public class LabJob {
    private static final int METRICS_INTERVAL_SECONDS = 5;

    public static void main(String[] args) {
        // Must be the first line: see the comment of the method (Flink start on Windows).
        LocalFlink.useShortTempFolderForSockets();
        try {
            Parameters params = Parameters.parse(args);
            run(params);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.exit(1);
        } catch (Exception e) {
            if (rootCause(e) instanceof BindException) {
                System.err.println("Ports 8081-8090 are all busy: other runs of the lab are still open. Stop them and start again.");
                System.exit(1);
            }
            e.printStackTrace();
            System.err.println("The run failed: " + rootCause(e));
            System.exit(1);
        }
        // Flink leaves threads running, so the JVM is stopped explicitly.
        System.exit(0);
    }

    /** The first error in the chain of causes: Flink wraps the error of an operator several times. */
    static Throwable rootCause(Throwable error) {
        Throwable cause = error;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    static void run(Parameters params) throws Exception {
        RunLog.start(params.out);
        System.out.println(params.describe());
        LevelControl.start(params.prov);
        StreamExecutionEnvironment env = LocalFlink.createEnvironment(params);
        buildPipeline(env, params);

        long startedMs = System.currentTimeMillis();
        JobClient job = env.executeAsync("lab");
        String webUiUrl = MetricsPoller.findWebUiUrl(job.getJobID());
        System.out.println("Flink web UI: " + webUiUrl);
        watchUntilDone(job, params, webUiUrl, startedMs);
        double elapsedSeconds = (System.currentTimeMillis() - startedMs) / 1000.0;

        System.out.printf(Locale.ROOT, "Run time: %.1f s (includes the start of the job)%n", elapsedSeconds);
        if (params.hasBills()) {
            ControlSum.print();
        }
        System.out.println("Output folder: " + params.out);
    }

    /** Assembles the pipeline: which operators, in which order, with which parallelism. */
    static void buildPipeline(StreamExecutionEnvironment env, Parameters params) {
        Delay validateDelay = new Delay(params.validateDelayUs, params.busyWait);
        Delay enrichDelay = new Delay(params.enrichDelayUs, params.busyWait);
        Delay formatDelay = new Delay(params.formatDelayUs, params.busyWait);

        DataStream<MeterReading> readings = env
                .fromSource(MeterSource.create(params), WatermarkStrategy.noWatermarks(), "source")
                .setParallelism(1);

        DataStream<MeterReading> validReadings = readings
                .flatMap(new Validate(validateDelay))
                .name("validate")
                .setParallelism(params.validateParallelism);

        // Even distribution is the default of Flink between operators of different parallelism.
        // With keyBy all readings of one meter go to the same enrich subtask.
        DataStream<MeterReading> enrichInput = validReadings;
        if (params.partitionByKey) {
            enrichInput = validReadings.keyBy(reading -> reading.meterId);
        }

        DataStream<MeterReading> enrichedReadings = enrichInput
                .map(new Enrich(enrichDelay, params.simulator()))
                .name("enrich")
                .setParallelism(params.enrichParallelism);

        DataStream<String> csvLines;
        if (params.hasBills()) {
            csvLines = enrichedReadings
                    .keyBy(reading -> reading.meterId)
                    .flatMap(new BillStage(params.billReadings, params.writeUsPerByte))
                    .name("bill")
                    .setParallelism(params.billParallelism);
        } else {
            csvLines = enrichedReadings
                    .map(new Format(formatDelay))
                    .name("format")
                    .setParallelism(params.formatParallelism);
        }

        csvLines.sinkTo(CsvFileSink.create(params.out))
                .name("file-sink")
                .setParallelism(1);
    }

    /**
     * Prints the metrics every 5 s. A bounded job runs until all records are written;
     * an endless job is cancelled after params.seconds.
     */
    static void watchUntilDone(JobClient job, Parameters params, String webUiUrl, long startedMs) throws Exception {
        CompletableFuture<JobExecutionResult> jobResult = job.getJobExecutionResult();
        MetricsPoller poller = new MetricsPoller(webUiUrl, job.getJobID());
        poller.printHeader();

        while (!isDoneWithin(jobResult, METRICS_INTERVAL_SECONDS)) {
            poller.printSnapshot();

            long runningSeconds = (System.currentTimeMillis() - startedMs) / 1000;
            if (params.hasBills()) {
                LevelControl.onPoll(poller.secondsSinceStart(), poller.largestBackpressure());
            }
            if (!params.isBounded() && runningSeconds >= params.seconds) {
                job.cancel().get();
                return;
            }
        }
    }

    /** Waits up to the given time. Returns true if the job has finished, throws if the job failed. */
    static boolean isDoneWithin(CompletableFuture<JobExecutionResult> jobResult, int seconds) throws Exception {
        try {
            jobResult.get(seconds, TimeUnit.SECONDS);
            return true;
        } catch (TimeoutException stillRunning) {
            return false;
        }
    }
}
