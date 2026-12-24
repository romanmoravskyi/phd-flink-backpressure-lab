package lab;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class AnalysisTest {

    @Test
    void speedupIsTimeAtOneDividedByTimeAtP() {
        assertEquals(4.0, Analysis.speedup(30.0, 7.5), 1e-9);
        assertEquals(1.0, Analysis.speedup(30.0, 30.0), 1e-9);
    }

    @Test
    void efficiencyIsSpeedupDividedByP() {
        assertEquals(1.0, Analysis.efficiency(4.0, 4), 1e-9);
        assertEquals(0.5, Analysis.efficiency(4.0, 8), 1e-9);
    }

    @Test
    void amdahlForFiveSixthsParallelShare() {
        assertEquals(2.667, Analysis.amdahl(5 / 6.0, 4), 0.001);
        assertEquals(1.0, Analysis.amdahl(5 / 6.0, 1), 1e-9);
    }

    @Test
    void amdahlWithFullyParallelWorkEqualsP() {
        assertEquals(8.0, Analysis.amdahl(1.0, 8), 1e-9);
    }

    @Test
    void amdahlWithFullySerialWorkEqualsOne() {
        assertEquals(1.0, Analysis.amdahl(0.0, 8), 1e-9);
    }
}
