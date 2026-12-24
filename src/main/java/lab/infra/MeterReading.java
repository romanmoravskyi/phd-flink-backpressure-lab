package lab.infra;

/** One smart-meter reading. Public fields and an empty constructor let Flink serialise it as a POJO. */
public class MeterReading {
    public int meterId;
    public long seq;
    public long createdMs;
    public double kwh;
    public double voltage;
    public double cost;
    /** The enrich subtask that calculated the cost. */
    public int enrichSubtask;
    /** For the control sum at the end of a run only. */
    public double auditKwh;

    public MeterReading() {}
}
