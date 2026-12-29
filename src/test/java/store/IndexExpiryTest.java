package store;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Checks that the secondary indexes (Trie and AVL tree) never disagree with the
 * data in the shards, also when keys expire or when threads race on the same key.
 */
public class IndexExpiryTest {

    /**
     * Bug 5: a GET that finds an expired key must not leave the key in the
     * PREFIX and RANGE results.
     */
    @Test
    public void expiredKeyReadByGetLeavesPrefixAndRangeResults() throws Exception {
        KeyValueStore store = new ShardedCacheStore(100, 4);
        store.setEx("temp:1", "x", 1);
        Thread.sleep(1200);

        assertNull(store.get("temp:1"));
        assertEquals(List.of(), store.prefixMatch("temp:", 100));
        assertEquals(List.of(), store.range("temp:", "temp:~", 100));

        // After a full cleaner cycle the key must still be gone.
        Thread.sleep(5500);
        assertEquals(List.of(), store.prefixMatch("temp:", 100));
        assertEquals(List.of(), store.range("temp:", "temp:~", 100));
    }

    /**
     * Bug 5: the same pattern existed in TTL.
     */
    @Test
    public void expiredKeyReadByTtlLeavesPrefixResults() throws Exception {
        KeyValueStore store = new ShardedCacheStore(100, 4);
        store.setEx("temp:2", "x", 1);
        Thread.sleep(1200);

        assertEquals(-2, store.ttl("temp:2"));
        assertEquals(List.of(), store.prefixMatch("temp:", 100));
    }

    /**
     * SET and DELETE on the same key from different threads must leave the
     * indexes in the same state as the shards.
     */
    @Test
    public void indexesMatchDataAfterConcurrentSetAndDelete() throws Exception {
        String[] keys = {"race:a", "race:b", "race:c", "race:d"};
        for (int round = 0; round < 20; round++) {
            KeyValueStore store = new ShardedCacheStore(1000, 2);
            CountDownLatch start = new CountDownLatch(1);
            List<Thread> workers = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                final long seed = round * 100L + t;
                Thread worker = new Thread(() -> {
                    Random random = new Random(seed);
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        return;
                    }
                    for (int i = 0; i < 5000; i++) {
                        String key = keys[random.nextInt(keys.length)];
                        if (random.nextBoolean()) store.set(key, "v");
                        else store.delete(key);
                    }
                });
                workers.add(worker);
                worker.start();
            }
            start.countDown();
            for (Thread worker : workers) worker.join();

            List<String> indexed = store.prefixMatch("race:", 100);
            List<String> ranged = store.range("race:", "race:~", 100);
            for (String key : keys) {
                boolean exists = store.exists(key);
                assertEquals(exists, indexed.contains(key), "round " + round + ": Trie disagrees for " + key);
                assertEquals(exists, ranged.contains(key), "round " + round + ": AVL disagrees for " + key);
            }
        }
    }
}
