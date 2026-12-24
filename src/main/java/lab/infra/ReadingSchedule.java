package lab.infra;

import java.io.Serializable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import org.apache.flink.api.connector.source.util.ratelimit.RateLimiter;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;

/**
 * When the meters send every reading of a run with bills: ratePerSec, between burstFrom and burstTo
 * burstRate, then ratePerSec again. A reading keeps this time even if the pipeline takes it later,
 * so its latency includes the time it waited outside the pipeline.
 */
public class ReadingSchedule implements Serializable {
    /** Start of the run. Shared by the source and its rate limiter, which live in one process. */
    private static volatile long startedMs;

    private final double rate;
    private final double burstRate;
    private final double burstFrom;
    private final double burstTo;

    public ReadingSchedule(Parameters params) {
        rate = params.ratePerSec;
        burstRate = params.burstRate > 0 ? params.burstRate : params.ratePerSec;
        burstFrom = params.burstFrom;
        burstTo = params.burstTo;
    }

    /** The moment the reading is sent, seconds from the start of the run. */
    double secondOf(long number) {
        double beforeBurst = rate * burstFrom;
        double beforeEnd = beforeBurst + burstRate * (burstTo - burstFrom);
        if (number < beforeBurst) {
            return number / rate;
        }
        if (number < beforeEnd) {
            return burstFrom + (number - beforeBurst) / burstRate;
        }
        return burstTo + (number - beforeEnd) / rate;
    }

    long sentMs(long number) {
        return startedMs + (long) (secondOf(number) * 1000);
    }

    /** Lets a reading into the pipeline not earlier than the meters send it. */
    RateLimiterStrategy rateLimiter() {
        return parallelism -> new RateLimiter() {
            private long nextNumber;

            @Override
            public CompletionStage<Void> acquire() {
                if (nextNumber == 0) {
                    startedMs = System.currentTimeMillis();
                }
                long waitMs = sentMs(nextNumber++) - System.currentTimeMillis();
                if (waitMs <= 0) {
                    return CompletableFuture.completedFuture(null);
                }
                return CompletableFuture.runAsync(
                        () -> { }, CompletableFuture.delayedExecutor(waitMs, TimeUnit.MILLISECONDS));
            }
        };
    }
}
