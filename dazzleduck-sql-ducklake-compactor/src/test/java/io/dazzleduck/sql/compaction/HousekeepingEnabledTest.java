package io.dazzleduck.sql.compaction;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** {@code housekeeping_enabled}: off, the service never runs housekeeping and its share goes to the tiers. */
class HousekeepingEnabledTest {

    private static final String DB = "lake";

    private static CompactionConfig config(boolean housekeepingEnabled) {
        return config(housekeepingEnabled, DataRetentionConfig.DISABLED);
    }

    private static CompactionConfig config(boolean housekeepingEnabled, DataRetentionConfig retention) {
        CompactionTier minor = CompactionTier.of("minor", 0, 8_000_000, 16_000_000, 12)
                .withIdleSleep(Duration.ofMinutes(10));
        return new CompactionConfig(List.of(DB), List.of(minor), housekeepingEnabled, Duration.ofSeconds(1),
                Duration.ofMinutes(5), List.of(), 0, 10, false, null, retention, SpillBudget.DEFAULT_DIRECTORY, -1);
    }

    /** Starts the service with a housekeeper that counts its calls, and returns the count after {@code wait}. */
    private static int housekeepingRuns(boolean housekeepingEnabled, Duration wait) throws Exception {
        AtomicInteger runs = new AtomicInteger();
        CompactionState state = new CompactionState(new SimpleMeterRegistry(), List.of(DB), List.of("minor"));
        try (CompactionService service = new CompactionService(config(housekeepingEnabled), null,
                new FakeTierCompactor(), database -> runs.incrementAndGet(), null, state,
                new CompactionRunLog(10), new TableLeases(), Clock.systemUTC())) {
            service.start();
            long deadline = System.nanoTime() + wait.toNanos();
            while (System.nanoTime() < deadline && !(housekeepingEnabled && runs.get() > 0)) {
                Thread.sleep(20);
            }
        }
        return runs.get();
    }

    @Test
    void housekeepingRunsWhenEnabled() throws Exception {
        assertTrue(housekeepingRuns(true, Duration.ofSeconds(10)) > 0, "the control: a 1s frequency runs it");
    }

    @Test
    void housekeepingNeverRunsWhenDisabled() throws Exception {
        assertEquals(0, housekeepingRuns(false, Duration.ofMillis(2500)), "2.5 cycles of a 1s frequency");
    }

    @Test
    void theSchedulerHasNoHousekeepingThreadWhenDisabled() {
        assertEquals(3, CompactionService.schedulerJobsPerDatabase(true, true));
        assertEquals(2, CompactionService.schedulerJobsPerDatabase(true, false));
        assertEquals(2, CompactionService.schedulerJobsPerDatabase(false, true));
        assertEquals(1, CompactionService.schedulerJobsPerDatabase(false, false), "the file-count refresh");
    }

    @Test
    void theTiersGetHousekeepingsShareWhenItIsDisabled() {
        assertEquals(MemoryBudget.TIERS, MemoryBudget.tiersShare(config(true)), 1e-9);
        assertEquals(MemoryBudget.TIERS + MemoryBudget.HOUSEKEEPING, MemoryBudget.tiersShare(config(false)), 1e-9);
    }

    @Test
    void housekeepingSeriesAreNotRegisteredWhenDisabled() {
        SimpleMeterRegistry on = new SimpleMeterRegistry();
        new CompactionState(on, List.of(DB), List.of("minor"), true);
        assertNotNull(on.find("ducklake.snapshots.unexpired").gauge());
        assertNotNull(on.find("ducklake.files.rewritten").functionCounter());
        assertNotNull(on.find("ducklake.compaction.failures").tag("type", "housekeeping").functionCounter());

        SimpleMeterRegistry off = new SimpleMeterRegistry();
        new CompactionState(off, List.of(DB), List.of("minor"), false);
        assertNull(off.find("ducklake.snapshots.unexpired").gauge(), "no permanent -1 to sum across servers");
        assertNull(off.find("ducklake.files.rewritten").functionCounter());
        assertNull(off.find("ducklake.compaction.failures").tag("type", "housekeeping").functionCounter());
        assertNotNull(off.find("ducklake.compaction.failures").tag("type", "minor").functionCounter(), "tiers keep theirs");
        assertNotNull(off.find("ducklake.compaction.failures").tag("type", "retention").functionCounter());
    }

    @Test
    void disablingHousekeepingWarnsAtStartupAndMoreSoWithRetention() {
        assertEquals(List.of(), config(true).housekeepingWarnings());

        List<String> off = config(false).housekeepingWarnings();
        assertEquals(1, off.size(), off.toString());
        assertTrue(off.get(0).contains("never expires snapshots") && off.get(0).contains("snapshot_retention"), off.get(0));

        DataRetentionConfig retention = new DataRetentionConfig(true, Duration.ofHours(1), "lake.main.retention_policy", List.of());
        assertEquals(List.of(), config(true, retention).housekeepingWarnings(), "retention belongs with housekeeping");
        List<String> both = config(false, retention).housekeepingWarnings();
        assertEquals(2, both.size(), both.toString());
        assertTrue(both.get(1).contains("data_retention"), both.get(1));
    }
}
