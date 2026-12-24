package lab;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class EnrichTest {

    @Test
    void costIsEnergyMultipliedByTariff() {
        assertEquals(4.32, Enrich.cost(1.0), 1e-9);
        assertEquals(10.8, Enrich.cost(2.5), 1e-9);
    }

    @Test
    void noEnergyCostsNothing() {
        assertEquals(0.0, Enrich.cost(0.0), 1e-9);
    }
}
