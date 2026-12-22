package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** M1-38: a seed that a failure names repeats the schedule. */
class PointInstallStormPlanTest {
    @Test
    void aSeedFixesTheSchedule() {
        assertEquals(schedule(42, 12), schedule(42, 12));
        assertEquals(schedule(42, 6), schedule(42, 12).subList(0, 6), "extra rounds do not change the first ones");
        assertNotEquals(schedule(42, 12), schedule(43, 12));
    }

    @Test
    void everyKindOfFaultComesUp() {
        for (long seed = 0; seed < 200; seed++) {
            var kinds = EnumSet.noneOf(PointInstallStormIT.Kind.class);
            schedule(seed, 12).forEach(round -> round.faults().forEach(fault -> kinds.add(fault.kind())));
            assertEquals(EnumSet.allOf(PointInstallStormIT.Kind.class), kinds, "seed " + seed);
        }
    }

    private static List<PointInstallStormIT.Round> schedule(long seed, int rounds) {
        var random = new Random(seed);
        var due = new ArrayList<PointInstallStormIT.Kind>();
        var schedule = new ArrayList<PointInstallStormIT.Round>();
        for (int round = 0; round < rounds; round++) {
            schedule.add(PointInstallStormIT.plan(random, due));
        }
        return schedule;
    }
}
