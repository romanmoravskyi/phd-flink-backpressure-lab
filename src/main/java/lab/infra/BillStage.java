package lab.infra;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

import lab.Enrich;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.UrdAccumulator;
import org.romanmoravskyi.phd.provenance.model.UrdData;
import org.romanmoravskyi.phd.provenance.strategy.ListAggregateStrategy;
import org.romanmoravskyi.phd.provenance.strategy.NoProvenanceAggregateStrategy;
import org.romanmoravskyi.phd.provenance.strategy.ProvenanceAggregateStrategy;
import org.romanmoravskyi.phd.provenance.strategy.SummaryAggregateStrategy;
import org.romanmoravskyi.phd.provenance.tuple.BaseTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;

/**
 * Stage 3 of a run with bills: every billReadings readings of one meter make one bill. The phd-urd
 * library remembers what the bill was made of, as much as the provenance level allows. One CSV line:
 * meterId, seq, createdMs, writtenMs, latencyMs (all of the last reading), kwh, cost, level, prov.
 */
public class BillStage extends RichFlatMapFunction<MeterReading, String> {
    private final int billReadings;
    private final int writeUsPerByte;
    /** Bills that still wait for readings. Kept in memory only: the lab never restarts a failed run. */
    private transient Map<Integer, OpenBill> openBills;

    public BillStage(int billReadings, int writeUsPerByte) {
        this.billReadings = billReadings;
        this.writeUsPerByte = writeUsPerByte;
    }

    @Override
    public void flatMap(MeterReading reading, Collector<String> output) throws Exception {
        if (openBills == null) {
            openBills = new HashMap<>();
        }
        // The first reading fixes the level: a bill never mixes two levels.
        OpenBill openBill = openBills.computeIfAbsent(reading.meterId, meter -> new OpenBill(LevelControl.level()));
        openBill.add(new Traced(reading));
        if (openBill.readings < billReadings) {
            return;
        }
        openBills.remove(reading.meterId);

        Traced bill = openBill.getAggregatedResult();
        String content = String.format(Locale.ROOT, "%.3f,%.3f,%s,%s",
                openBill.kwh, openBill.cost, openBill.level, provenanceText(bill, openBill.level));
        // The whole line with its line break, the same length that CsvStats prints.
        int lineBytes = csvLine(reading, System.currentTimeMillis(), content).length() + 1;
        new Delay((long) writeUsPerByte * lineBytes, true).pause();
        ControlSum.add(openBill.level, openBill.cost, openBill.auditKwh * Enrich.TARIFF);
        output.collect(csvLine(reading, System.currentTimeMillis(), content));
    }

    private static String csvLine(MeterReading last, long writtenMs, String content) {
        return String.format(Locale.ROOT, "%d,%d,%d,%d,%d,%s",
                last.meterId, last.seq, last.createdMs, writtenMs, writtenMs - last.createdMs, content);
    }

    /** DETAILED: seq:enrichSubtask:kwh:cost; for every reading. SUMMARY: number of readings. NONE: empty. */
    private static String provenanceText(Traced bill, ProvenanceLevel level) {
        if (level == ProvenanceLevel.NONE) {
            return "";
        }
        if (level == ProvenanceLevel.SUMMARY) {
            return String.valueOf(bill.getUrdData().getSummaryProvenance().getTupleCount());
        }
        StringBuilder text = new StringBuilder();
        for (UrdTuple source : bill.getUrdData().getAggregateListProvenance()) {
            MeterReading reading = ((Traced) source).reading;
            text.append(String.format(Locale.ROOT, "%d:%d:%.3f:%.3f;",
                    reading.seq, reading.enrichSubtask, reading.kwh, reading.cost));
        }
        return text.toString();
    }

    private static ProvenanceAggregateStrategy strategyFor(ProvenanceLevel level) {
        switch (level) {
            case DETAILED:
                return new ListAggregateStrategy();
            case SUMMARY:
                return new SummaryAggregateStrategy();
            default:
                return new NoProvenanceAggregateStrategy();
        }
    }

    /** A reading or a bill as phd-urd sees it. It never leaves this stage, so Flink does not serialise it. */
    private static class Traced extends BaseTuple implements UrdTuple {
        private final UrdData urdData = new UrdData();
        private final MeterReading reading;

        Traced(MeterReading reading) {
            this.reading = reading;
        }

        @Override
        public void initUrd(UrdTupleType type) {
            urdData.init(type);
        }

        @Override
        public UrdData getUrdData() {
            return urdData;
        }
    }

    /** A bill being made: phd-urd collects the provenance, this class sums the energy and the cost. */
    private static class OpenBill extends UrdAccumulator<Traced, Traced> {
        private final ProvenanceLevel level;
        private int readings;
        private double kwh;
        private double cost;
        private double auditKwh;

        OpenBill(ProvenanceLevel level) {
            super(() -> strategyFor(level));
            this.level = level;
        }

        @Override
        protected void doAdd(Traced traced) {
            readings++;
            kwh += traced.reading.kwh;
            cost += traced.reading.cost;
            auditKwh += traced.reading.auditKwh;
        }

        @Override
        protected Traced doGetAggregatedResult() {
            return new Traced(null);
        }
    }
}
