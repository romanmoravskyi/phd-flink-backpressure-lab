package lab;

import java.util.Locale;

/** Ready-made: the table of step 3. Put your own delays and measured times here and run the class. */
public class Calc {
    // Delays of the variant, microseconds: the slow stage (d) and the serial stage (d0).
    private static final double SLOW_DELAY_US = 5000;
    private static final double SERIAL_DELAY_US = 1000;

    // Parallelism of the slow stage and the measured time T(p) in seconds.
    private static final int[] PARALLELISM = {1, 2};
    private static final double[] SECONDS = {30.0, 15.0};

    public static void main(String[] args) {
        double parallelShare = SLOW_DELAY_US / (SLOW_DELAY_US + SERIAL_DELAY_US);
        System.out.println("p;T;S;E;Amdahl");
        for (int i = 0; i < PARALLELISM.length; i++) {
            int p = PARALLELISM[i];
            double speedup = Analysis.speedup(SECONDS[0], SECONDS[i]);
            System.out.printf(Locale.ROOT, "%d;%.2f;%.2f;%.2f;%.2f%n",
                    p, SECONDS[i], speedup, Analysis.efficiency(speedup, p), Analysis.amdahl(parallelShare, p));
        }
    }
}
