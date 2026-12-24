package lab;

import lab.infra.Delay;
import lab.infra.MeterReading;
import lab.simulator.MeterSimulator;

import org.apache.flink.api.common.functions.RichMapFunction;

/** Stage 2: adds the cost of the consumed energy to the reading. */
public class Enrich extends RichMapFunction<MeterReading, MeterReading> {
    public static final double TARIFF = 4.32;

    private final Delay delay;
    private final MeterSimulator simulator;

    public Enrich(Delay delay, MeterSimulator simulator) {
        this.delay = delay;
        this.simulator = simulator;
    }

    @Override
    public MeterReading map(MeterReading reading) throws Exception {
        delay.pause();

        reading.enrichSubtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        // With case=0 (the default) the simulator changes nothing.
        reading.cost = simulator.pass("enrich", reading.enrichSubtask, reading.seq, cost(reading.kwh));
        return reading;
    }

    /** Cost of the consumed energy: the energy in kWh multiplied by TARIFF. */
    static double cost(double kwh) {
        // TODO: обчислити вартість: енергія, помножена на TARIFF
        throw new UnsupportedOperationException("TODO: implement Enrich.cost");
    }
}
