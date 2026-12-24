package lab;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.romanmoravskyi.phd.provenance.ProvenanceLevel.DETAILED;
import static org.romanmoravskyi.phd.provenance.ProvenanceLevel.NONE;
import static org.romanmoravskyi.phd.provenance.ProvenanceLevel.SUMMARY;

import org.junit.jupiter.api.Test;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;

/** Describes the rule with its first constants. If you change a constant, some tests are expected to fail. */
class LevelRuleTest {

    /** Feeds the polls one after another and returns the last level. */
    private static ProvenanceLevel after(ProvenanceLevel start, double... polls) {
        LevelRule rule = new LevelRule();
        ProvenanceLevel level = start;
        for (double backpressure : polls) {
            level = rule.next(level, backpressure);
        }
        return level;
    }

    @Test
    void oneOverloadedPollChangesNothing() {
        assertEquals(DETAILED, after(DETAILED, 0.9));
    }

    @Test
    void twoOverloadedPollsLowerTheLevelByOneStep() {
        assertEquals(SUMMARY, after(DETAILED, 0.9, 0.9));
        assertEquals(SUMMARY, after(DETAILED, 0.9, 0.9, 0.9));
        assertEquals(NONE, after(DETAILED, 0.9, 0.9, 0.9, 0.9));
    }

    @Test
    void calmPollBreaksTheRowOfOverloadedPolls() {
        assertEquals(DETAILED, after(DETAILED, 0.9, 0.0, 0.9));
    }

    @Test
    void threeCalmPollsRaiseTheLevelByOneStep() {
        assertEquals(NONE, after(NONE, 0.0, 0.0));
        assertEquals(SUMMARY, after(NONE, 0.0, 0.0, 0.0));
        assertEquals(DETAILED, after(NONE, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0));
    }

    @Test
    void thresholdOfOverloadDependsOnTheLevel() {
        assertEquals(SUMMARY, after(DETAILED, 0.3, 0.3));
        assertEquals(SUMMARY, after(SUMMARY, 0.4, 0.4));
        assertEquals(NONE, after(SUMMARY, 0.5, 0.5));
    }

    @Test
    void pollBetweenTheThresholdsBreaksTheRowOfCalmPolls() {
        assertEquals(SUMMARY, after(SUMMARY, 0.0, 0.0, 0.4, 0.0, 0.0));
    }

    @Test
    void levelStaysInsideTheSet() {
        assertEquals(NONE, after(NONE, 0.9, 0.9));
        assertEquals(DETAILED, after(DETAILED, 0.0, 0.0, 0.0));
    }
}
