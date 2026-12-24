package lab;

import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.level.DefaultLevels;
import org.romanmoravskyi.phd.provenance.level.LevelTransitionPolicy;

/**
 * Chooses the provenance level of new bills from the backpressure of the pipeline. The program calls
 * next every 5 s when prov=adaptive.
 */
public class LevelRule implements LevelTransitionPolicy<ProvenanceLevel, Double> {
    /** Backpressure from which the pipeline is overloaded: at DETAILED and at the lower levels. */
    static final double OVERLOAD_AT_DETAILED = 0.30;
    static final double OVERLOAD_AT_SUMMARY = 0.50;
    /** Below this backpressure the pipeline is calm. */
    static final double CALM = 0.30;
    /** How many polls in a row are needed to go one level down and one level up. */
    static final int POLLS_DOWN = 2;
    static final int POLLS_UP = 3;

    private int overloadedPolls;
    private int calmPolls;

    @Override
    public ProvenanceLevel initial() {
        return DefaultLevels.SET.highest();
    }

    /**
     * The level for new bills. POLLS_DOWN overloaded polls in a row lower it by one step, POLLS_UP calm
     * polls in a row raise it by one step. A poll that breaks the row resets its counter; after a change
     * of the level both counters start from zero. DefaultLevels.SET.stepDown and stepUp give the
     * neighbouring level.
     */
    @Override
    public ProvenanceLevel next(ProvenanceLevel current, Double backpressure) {
        // TODO: порахувати поспіль опитування з перевантаженням і спокійні та повернути новий рівень
        throw new UnsupportedOperationException("TODO: implement LevelRule.next");
    }
}
