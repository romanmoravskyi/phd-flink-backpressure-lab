package lab.infra;

import java.io.Serializable;

/** Artificial processing time of one record: models an operator that needs a fixed time per record. */
public class Delay implements Serializable {
    private final long micros;
    private final boolean busyWait;

    /**
     * @param micros   time per record in microseconds, 0 means no delay
     * @param busyWait true: spin on a CPU core (precise); false: Thread.sleep (imprecise on Windows)
     */
    public Delay(long micros, boolean busyWait) {
        this.micros = micros;
        this.busyWait = busyWait;
    }

    /** Waits for the configured time. Call it once per record. */
    public void pause() throws InterruptedException {
        if (micros <= 0) {
            return;
        }
        if (busyWait) {
            long endNanos = System.nanoTime() + micros * 1000;
            while (System.nanoTime() < endNanos) {
                Thread.onSpinWait();
            }
        } else {
            long millis = micros / 1000;
            int extraNanos = (int) (micros % 1000) * 1000;
            Thread.sleep(millis, extraNanos);
        }
    }
}
