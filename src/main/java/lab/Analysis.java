package lab;

/** Formulas for the analysis of the scaling measurements. */
public class Analysis {

    /** Speedup: the run time with parallelism 1 divided by the run time with parallelism p. */
    static double speedup(double t1, double tp) {
        // TODO: обчислити пришвидшення
        throw new UnsupportedOperationException("TODO: implement Analysis.speedup");
    }

    /** Efficiency: the speedup divided by the parallelism p. */
    static double efficiency(double speedup, int p) {
        // TODO: обчислити ефективність
        throw new UnsupportedOperationException("TODO: implement Analysis.efficiency");
    }

    /**
     * Speedup predicted by Amdahl's law: one divided by the sum of the serial share and the parallel
     * share divided by p, where the serial share is one minus the parallel share.
     */
    static double amdahl(double parallelShare, int p) {
        // TODO: обчислити пришвидшення за законом Амдала
        throw new UnsupportedOperationException("TODO: implement Analysis.amdahl");
    }
}
