package lab.infra;

import java.util.Locale;

import lab.LevelRule;

import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.level.DefaultLevels;

/**
 * The current provenance level. With prov=adaptive the rule of the student chooses it after every
 * poll of the metrics. A static field is enough only because local mode runs in one Java process.
 */
public class LevelControl {
    private static volatile ProvenanceLevel level = ProvenanceLevel.NONE;
    private static LevelRule rule;

    static ProvenanceLevel level() {
        return level;
    }

    public static void start(String prov) {
        if (prov.equals("adaptive")) {
            rule = new LevelRule();
            level = rule.initial();
        } else {
            level = DefaultLevels.SET.parse(prov);
        }
    }

    /** backpressure: the largest share of time (0..1) under backpressure since the last poll, NaN = unknown. */
    public static void onPoll(long second, double backpressure) {
        if (Double.isNaN(backpressure)) {
            return;
        }
        ProvenanceLevel before = level;
        if (rule != null) {
            level = rule.next(before, backpressure);
        }
        System.out.printf(Locale.ROOT, "%d;LEVEL;%s;backpressure=%.2f%s%n",
                second, level, backpressure, level == before ? "" : ";was " + before);
    }
}
