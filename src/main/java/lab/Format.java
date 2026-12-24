package lab;

import java.util.Locale;

import lab.infra.Delay;
import lab.infra.MeterReading;

import org.apache.flink.api.common.functions.RichMapFunction;

/**
 * Stage 3: turns the reading into one CSV line with the columns
 * meterId, seq, createdMs, writtenMs, latencyMs, kwh, cost.
 */
public class Format extends RichMapFunction<MeterReading, String> {
    private final Delay delay;

    public Format(Delay delay) {
        this.delay = delay;
    }

    @Override
    public String map(MeterReading reading) throws Exception {
        delay.pause();

        long writtenMs = System.currentTimeMillis();
        return toCsv(reading, writtenMs);
    }

    /**
     * One CSV line: meterId, seq, createdMs, writtenMs, latencyMs, kwh, cost, separated by commas.
     * latencyMs is writtenMs minus createdMs. kwh and cost have three digits after the decimal point;
     * the decimal separator is always a point, whatever the locale of the computer.
     */
    static String toCsv(MeterReading reading, long writtenMs) {
        // TODO: сформувати рядок CSV із семи стовпців (String.format з Locale.ROOT)
        throw new UnsupportedOperationException("TODO: implement Format.toCsv");
    }
}
