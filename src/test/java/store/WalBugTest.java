package store;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Regression tests for bugs found in the write-ahead log.
 * Every test writes through a WalDecorator, closes it normally, then rebuilds
 * a fresh store from the log file and checks that nothing was lost or changed.
 */
public class WalBugTest {

    @TempDir
    Path tempDir;

    private String logFile(String name) {
        return tempDir.resolve(name).toString();
    }

    private static WalDecorator open(String log) {
        return new WalDecorator(new ShardedCacheStore(100_000, 16), log);
    }

    private static WalDecorator reopen(String log) {
        WalDecorator wal = open(log);
        wal.replayLog();
        return wal;
    }

    /**
     * Bug 1: writes that arrive while a compaction is running must survive the
     * file swap. Every key is checked, not just one.
     */
    @Test
    public void compactionKeepsEveryKeyWrittenDuringCompaction() throws Exception {
        String log = logFile("bug1.log");
        WalDecorator wal = open(log);
        for (int i = 0; i < 30_000; i++) {
            wal.set("key:" + i, "value:" + i);
        }
        Thread.sleep(500);
        wal.close();
        assertTrue(wal.getCompactionCount() >= 1, "the test must trigger at least one compaction");

        WalDecorator recovered = reopen(log);
        int missing = 0;
        for (int i = 0; i < 30_000; i++) {
            if (!("value:" + i).equals(recovered.get("key:" + i))) missing++;
        }
        recovered.close();
        assertEquals(0, missing, "keys missing after restart");
    }

    /**
     * Bug 2: an INCR that is both inside the snapshot and still waiting in the
     * queue must not be counted twice after restart.
     */
    @Test
    public void incrementsAreNotCountedTwiceAfterCompaction() throws Exception {
        for (int round = 0; round < 5; round++) {
            String log = logFile("bug2-" + round + ".log");
            WalDecorator wal = open(log);
            for (int i = 0; i < 30_000; i++) {
                wal.incr("counter");
            }
            wal.close();

            WalDecorator recovered = reopen(log);
            String value = recovered.get("counter");
            recovered.close();
            assertEquals("30000", value, "counter after restart, round " + round);
        }
    }

    /**
     * Bug 3: once the data set has 10,000 keys or more, a single write must not
     * start another full compaction.
     */
    @Test
    public void compactionDoesNotRunAfterEveryWriteOnALargeDataSet() throws Exception {
        WalDecorator wal = open(logFile("bug3.log"));
        for (int i = 0; i < 20_000; i++) {
            wal.set("key:" + i, "v");
        }
        Thread.sleep(1500);
        int before = wal.getCompactionCount();

        for (int i = 0; i < 20; i++) {
            wal.set("extra:" + i, "v");
            Thread.sleep(50);
        }
        Thread.sleep(1000);
        int after = wal.getCompactionCount();
        wal.close();

        assertEquals(before, after, "20 single writes must not start any compaction");
    }

    /**
     * Bug 4: a key that expired before the restart must stay expired.
     */
    @Test
    public void expiredKeyDoesNotComeBackAfterRestart() throws Exception {
        String log = logFile("bug4.log");
        WalDecorator wal = open(log);
        wal.setEx("session", "abc", 1);
        Thread.sleep(1500);
        assertNull(wal.get("session"));
        wal.close();

        WalDecorator recovered = reopen(log);
        assertNull(recovered.get("session"), "expired key came back after restart");
        assertEquals(-2, recovered.ttl("session"));
        recovered.close();
    }

    /**
     * Bug 4: a key that has not expired keeps its original deadline, it does not
     * get its full time again on every restart.
     */
    @Test
    public void restartDoesNotResetTheRemainingTime() throws Exception {
        String log = logFile("bug4b.log");
        WalDecorator wal = open(log);
        wal.setEx("session", "abc", 4);
        Thread.sleep(2200);
        wal.close();

        WalDecorator recovered = reopen(log);
        long ttl = recovered.ttl("session");
        recovered.close();
        assertTrue(ttl >= 0 && ttl <= 2, "remaining seconds after restart: " + ttl);
    }

    /**
     * Bug 6: when several threads write the same keys, the order in the log must
     * be the same as the order in memory, so the restart gives the same values.
     */
    @Test
    public void logOrderMatchesMemoryOrderUnderConcurrentWrites() throws Exception {
        int threads = 8;
        int keys = 1200; // 8 x 1200 log entries stays below the compaction threshold
        for (int round = 0; round < 10; round++) {
            String log = logFile("bug6-" + round + ".log");
            WalDecorator wal = open(log);
            CountDownLatch start = new CountDownLatch(1);
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int id = t;
                Thread worker = new Thread(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        return;
                    }
                    // All threads walk the same keys at the same time, so every key is contested.
                    for (int k = 0; k < keys; k++) {
                        wal.set("k" + k, "t" + id);
                    }
                });
                workers.add(worker);
                worker.start();
            }
            start.countDown();
            for (Thread worker : workers) worker.join();

            Map<String, String> inMemory = new HashMap<>();
            for (int k = 0; k < keys; k++) inMemory.put("k" + k, wal.get("k" + k));
            wal.close();

            WalDecorator recovered = reopen(log);
            int different = 0;
            for (int k = 0; k < keys; k++) {
                if (!inMemory.get("k" + k).equals(recovered.get("k" + k))) different++;
            }
            recovered.close();
            assertEquals(0, different, "round " + round + ": keys with a different value after restart");
        }
    }

    /**
     * Bug 7: a value that cannot be written to the log is refused with a clear
     * error, and later writes are still saved.
     */
    @Test
    public void tooLongValueIsRefusedAndLoggingContinues() throws Exception {
        String log = logFile("bug7.log");
        WalDecorator wal = open(log);
        StringBuilder big = new StringBuilder();
        for (int i = 0; i < 70_000; i++) big.append('x');

        assertThrows(IllegalArgumentException.class, () -> wal.set("big", big.toString()));
        assertNull(wal.get("big"), "a refused value must not be stored in memory either");

        wal.set("after", "ok");
        wal.close();

        WalDecorator recovered = reopen(log);
        assertEquals("ok", recovered.get("after"));
        recovered.close();
    }

    /**
     * Bug 7: if the log file cannot be opened, the error is not hidden.
     */
    @Test
    public void logThatCannotBeOpenedIsReported() {
        File directory = tempDir.toFile();
        assertThrows(UncheckedIOException.class,
                () -> new WalDecorator(new ShardedCacheStore(10, 1), directory.getPath()));
    }

    /**
     * Extra bug: after a crash the log can end with half a record. New writes
     * must not be appended after it, or the next restart reads them wrongly.
     */
    @Test
    public void writesAfterRecoveringFromACutRecordSurviveTheNextRestart() throws Exception {
        String log = logFile("cut.log");
        WalDecorator wal = open(log);
        wal.set("before", "1");
        wal.close();

        // Simulate a crash in the middle of a record: 3 parts announced, 2 written.
        try (java.io.DataOutputStream out = new java.io.DataOutputStream(new java.io.FileOutputStream(log, true))) {
            out.writeInt(3);
            out.writeUTF("SET");
            out.writeUTF("half");
        }

        WalDecorator afterCrash = reopen(log);
        assertEquals("1", afterCrash.get("before"));
        afterCrash.set("after", "2");
        afterCrash.close();

        WalDecorator recovered = reopen(log);
        assertEquals("1", recovered.get("before"));
        assertEquals("2", recovered.get("after"), "a write made after the crash recovery was lost");
        assertNull(recovered.get("half"));
        recovered.close();
    }

    /**
     * Bug 8: a key with less than one second left must not become permanent
     * when a compaction saves it.
     */
    @Test
    public void keyWithLessThanOneSecondLeftDoesNotBecomePermanent() throws Exception {
        String log = logFile("bug8.log");
        WalDecorator wal = open(log);
        long start = System.currentTimeMillis();
        wal.setEx("short", "x", 1);
        Thread.sleep(150);
        for (int i = 0; i < 10_050; i++) {
            wal.set("fill:" + i, "v");
        }
        long deadline = start + 900;
        while (wal.getCompactionCount() == 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(wal.getCompactionCount() >= 1, "compaction must run while 'short' is still alive");
        wal.close();

        long wait = start + 1500 - System.currentTimeMillis();
        if (wait > 0) Thread.sleep(wait);

        WalDecorator recovered = reopen(log);
        assertNull(recovered.get("short"), "key became permanent after compaction");
        recovered.close();
    }
}
