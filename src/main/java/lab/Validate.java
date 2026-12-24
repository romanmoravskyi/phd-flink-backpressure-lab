package lab;

import lab.infra.Delay;
import lab.infra.MeterReading;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;

/** Stage 1: passes on only the readings with a voltage inside the allowed range. */
public class Validate extends RichFlatMapFunction<MeterReading, MeterReading> {
    static final double MIN_VOLTAGE = 207.0;
    static final double MAX_VOLTAGE = 253.0;

    private final Delay delay;

    public Validate(Delay delay) {
        this.delay = delay;
    }

    @Override
    public void flatMap(MeterReading reading, Collector<MeterReading> output) throws Exception {
        delay.pause();

        if (isValid(reading)) {
            output.collect(reading);
        }
    }

    /** True when the voltage of the reading is between MIN_VOLTAGE and MAX_VOLTAGE, both included. */
    static boolean isValid(MeterReading reading) {
        // TODO: перевірити, що напруга лежить у межах від MIN_VOLTAGE до MAX_VOLTAGE включно
        throw new UnsupportedOperationException("TODO: implement Validate.isValid");
    }
}
