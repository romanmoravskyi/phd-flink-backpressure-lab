package lab.infra;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;

/** The ready-made source of synthetic meter readings. */
public class MeterSource {

    public static DataGeneratorSource<MeterReading> create(Parameters params) {
        long numberOfRecords = params.isBounded() ? params.records : Long.MAX_VALUE;
        TypeInformation<MeterReading> recordType = TypeInformation.of(MeterReading.class);

        if (params.hasBills()) {
            ReadingSchedule schedule = new ReadingSchedule(params);
            return new DataGeneratorSource<>(
                    new MeterReadingGenerator(params, schedule), numberOfRecords, schedule.rateLimiter(), recordType);
        }
        MeterReadingGenerator generator = new MeterReadingGenerator(params, null);
        if (params.ratePerSec == 0) {
            // No rate limit: the source produces as fast as the pipeline accepts.
            return new DataGeneratorSource<>(generator, numberOfRecords, recordType);
        }
        return new DataGeneratorSource<>(
                generator, numberOfRecords, RateLimiterStrategy.perSecond(params.ratePerSec), recordType);
    }
}
