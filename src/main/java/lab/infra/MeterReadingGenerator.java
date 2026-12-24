package lab.infra;

import java.util.concurrent.ThreadLocalRandom;

import lab.simulator.MeterSimulator;
import lab.simulator.Sent;

import org.apache.flink.connector.datagen.source.GeneratorFunction;

/** Creates one synthetic meter reading for every sequence number. */
public class MeterReadingGenerator implements GeneratorFunction<Long, MeterReading> {
    private static final int HOT_METER_ID = 0;

    private final int meters;
    private final double hotMeterShare;
    private final MeterSimulator simulator;
    private final ReadingSchedule schedule;

    /**
     * @param params   meters, hotMeterShare and case are used here
     * @param schedule when every reading is sent; null = the moment the pipeline takes it
     */
    public MeterReadingGenerator(Parameters params, ReadingSchedule schedule) {
        this.meters = params.meters;
        this.hotMeterShare = params.hotMeterShare;
        this.simulator = params.simulator();
        this.schedule = schedule;
    }

    @Override
    public MeterReading map(Long sequenceNumber) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        boolean fromHotMeter = random.nextDouble() < hotMeterShare;
        int meterId = fromHotMeter ? HOT_METER_ID : random.nextInt(meters);
        double kwh = random.nextDouble(0.05, 1.5);
        // Mean 230 V, standard deviation 8 V: about 0.4 % of the readings fall outside 207-253 V.
        double voltage = 230 + random.nextGaussian() * 8;

        Sent sent = simulator.send(sequenceNumber, meterId, kwh, voltage);
        MeterReading reading = new MeterReading();
        reading.meterId = sent.meterId;
        reading.seq = sent.seq;
        reading.createdMs = schedule == null ? System.currentTimeMillis() : schedule.sentMs(sequenceNumber);
        reading.kwh = sent.kwh;
        reading.voltage = sent.voltage;
        reading.auditKwh = sent.auditKwh;
        return reading;
    }
}
