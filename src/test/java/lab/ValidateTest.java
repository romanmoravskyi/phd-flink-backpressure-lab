package lab;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import lab.infra.MeterReading;

import org.junit.jupiter.api.Test;

class ValidateTest {

    private static MeterReading readingWithVoltage(double voltage) {
        MeterReading reading = new MeterReading();
        reading.voltage = voltage;
        return reading;
    }

    @Test
    void typicalVoltagePasses() {
        assertTrue(Validate.isValid(readingWithVoltage(230.0)));
    }

    @Test
    void lowerLimitPasses() {
        assertTrue(Validate.isValid(readingWithVoltage(207.0)));
    }

    @Test
    void upperLimitPasses() {
        assertTrue(Validate.isValid(readingWithVoltage(253.0)));
    }

    @Test
    void voltageBelowLowerLimitIsDropped() {
        assertFalse(Validate.isValid(readingWithVoltage(206.9)));
    }

    @Test
    void voltageAboveUpperLimitIsDropped() {
        assertFalse(Validate.isValid(readingWithVoltage(253.1)));
    }
}
