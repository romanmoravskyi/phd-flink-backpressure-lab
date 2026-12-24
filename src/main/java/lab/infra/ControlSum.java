package lab.infra;

import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;

import org.romanmoravskyi.phd.provenance.ProvenanceLevel;

/** Compares what the finished bills charge with what had to be paid. Printed at the end of a run with bills. */
public class ControlSum {
    /** For every level: number of bills, charged, right. */
    private static final Map<ProvenanceLevel, double[]> SUMS = new EnumMap<>(ProvenanceLevel.class);

    static synchronized void add(ProvenanceLevel level, double charged, double right) {
        double[] sum = SUMS.computeIfAbsent(level, key -> new double[3]);
        sum[0]++;
        sum[1] += charged;
        sum[2] += right;
    }

    public static synchronized void print() {
        double charged = 0;
        double right = 0;
        for (double[] sum : SUMS.values()) {
            charged += sum[1];
            right += sum[2];
        }
        System.out.printf(Locale.ROOT, "Control sum: charged %.2f, right %.2f, overcharge %.2f (%.2f %%)%n",
                charged, right, charged - right, 100 * (charged / right - 1));
        for (Map.Entry<ProvenanceLevel, double[]> entry : SUMS.entrySet()) {
            double[] sum = entry.getValue();
            System.out.printf(Locale.ROOT, "  %s: %.0f bills, overcharge %.2f%n", entry.getKey(), sum[0], sum[1] - sum[2]);
        }
    }
}
