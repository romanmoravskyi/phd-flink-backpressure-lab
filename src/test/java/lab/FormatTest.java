package lab;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Locale;

import lab.infra.MeterReading;

import org.junit.jupiter.api.Test;

class FormatTest {

    private static MeterReading sampleReading() {
        MeterReading reading = new MeterReading();
        reading.meterId = 7;
        reading.seq = 42;
        reading.createdMs = 1000;
        reading.kwh = 0.5;
        reading.voltage = 230.0;
        reading.cost = 2.16;
        return reading;
    }

    @Test
    void lineHasSevenColumnsInTheRightOrder() {
        String line = Format.toCsv(sampleReading(), 1250);

        String[] columns = line.split(",", -1);
        assertEquals(7, columns.length);
        assertEquals("7", columns[0]);
        assertEquals("42", columns[1]);
        assertEquals("1000", columns[2]);
        assertEquals("1250", columns[3]);
        assertEquals("250", columns[4]);
        assertEquals("0.500", columns[5]);
        assertEquals("2.160", columns[6]);
    }

    @Test
    void latencyIsWrittenTimeMinusCreatedTime() {
        String line = Format.toCsv(sampleReading(), 4000);

        assertEquals("3000", line.split(",", -1)[4]);
    }

    @Test
    void costIsRoundedToThreeDigits() {
        MeterReading reading = sampleReading();
        reading.cost = 2.16049;

        String line = Format.toCsv(reading, 1250);

        assertEquals("7,42,1000,1250,250,0.500,2.160", line);
    }

    @Test
    void decimalSeparatorIsAPointInAnyLocale() {
        Locale defaultLocale = Locale.getDefault();
        Locale.setDefault(new Locale("uk", "UA"));
        try {
            String line = Format.toCsv(sampleReading(), 1250);

            assertEquals("7,42,1000,1250,250,0.500,2.160", line);
        } finally {
            Locale.setDefault(defaultLocale);
        }
    }
}
