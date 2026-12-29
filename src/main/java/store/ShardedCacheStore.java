package store;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * A distributed in-memory storage engine implementing Lock Striping for high concurrency.
 * The data is divided into independent shards, so reads of different shards never wait for each other.
 * The secondary indexes (Trie and AVL Tree) are protected by one global ReadWriteLock, so every
 * write still passes through that one lock when it updates the indexes.
 *
 * <p><b>How the indexes stay correct.</b> After a write, the index update does not replay "what I
 * just did". Under the index lock it reads the key's current state from its shard and copies it:
 * present in the shard means present in the indexes, missing means removed. Whoever updates the
 * index last therefore always copies the latest state, so two threads (or the TTL cleaner) racing
 * on the same key cannot leave the indexes out of step with the data.</p>
 */
public class ShardedCacheStore implements KeyValueStore {

    private final CacheShard[] shards;
    private final int numShards;

    private final Trie trie;
    private final AVLTree avlTree;
    private final ReadWriteLock indexLock = new ReentrantReadWriteLock();

    /**
     * Constructs a new ShardedCacheStore and initializes the background cleanup thread.
     *
     * @param totalCapacity The maximum number of elements the entire store can hold.
     * @param numShards     The number of independent memory shards to create.
     */
    public ShardedCacheStore(int totalCapacity, int numShards) {
        this.numShards = numShards;
        this.shards = new CacheShard[numShards];

        int capacityPerShard = Math.max(1, totalCapacity / numShards);

        for (int i = 0; i < numShards; i++) {
            this.shards[i] = new CacheShard(capacityPerShard);
        }

        this.trie = new Trie();
        this.avlTree = new AVLTree();

        startEvictionThread();
    }

    /**
     * Determines which shard is responsible for a given key based on its hash.
     *
     * @param key The key to route.
     * @return The corresponding CacheShard instance.
     */
    private CacheShard getShard(String key) {
        return shards[Math.abs(key.hashCode() % numShards)];
    }

    @Override
    public String get(String key) {
        return getShard(key).get(key);
    }

    @Override
    public Entry getEntry(String key) {
        return getShard(key).getEntry(key);
    }

    @Override
    public void set(String key, String value) {
        setExAt(key, value, 0);
    }

    @Override
    public void setEx(String key, String value, int seconds) {
        setExAt(key, value, System.currentTimeMillis() + (seconds * 1000L));
    }

    @Override
    public void setExAt(String key, String value, long expireAtMillis) {
        String evictedKey = getShard(key).set(key, value, expireAtMillis);
        if (evictedKey == null) syncIndexes(key);
        else syncIndexes(key, evictedKey);
    }

    @Override
    public boolean delete(String key) {
        boolean deleted = getShard(key).delete(key);
        if (deleted) syncIndexes(key);
        return deleted;
    }

    @Override
    public boolean exists(String key) {
        return getShard(key).exists(key);
    }

    @Override
    public Long incr(String key) {
        Long val = getShard(key).incr(key);
        // Only a new (or expired) key gets the value 1, so only then can its presence change.
        if (val == 1L) syncIndexes(key);
        return val;
    }

    @Override
    public long ttl(String key) {
        return getShard(key).ttl(key);
    }

    @Override
    public void flushAll() {
        // Holding the index lock while clearing makes a concurrent write either fully before
        // (cleared) or fully after (its index update waits and then copies the new state).
        indexLock.writeLock().lock();
        try {
            for (CacheShard shard : shards) {
                shard.clear();
            }
            trie.clear();
            avlTree.clear();
        } finally {
            indexLock.writeLock().unlock();
        }
    }

    /**
     * Copies the current state of the given keys from their shards into both indexes.
     * Lock order is always index lock, then shard lock; no code path takes them the other way.
     */
    private void syncIndexes(String... keys) {
        indexLock.writeLock().lock();
        try {
            for (String key : keys) {
                if (getShard(key).exists(key)) {
                    trie.insert(key);
                    avlTree.insert(key);
                } else {
                    trie.remove(key);
                    avlTree.delete(key);
                }
            }
        } finally {
            indexLock.writeLock().unlock();
        }
    }

    @Override
    public List<String> getAllKeys() {
        List<String> allKeys = new ArrayList<>();
        for (CacheShard shard : shards) {
            allKeys.addAll(shard.getAllKeys());
        }
        return allKeys;
    }

    @Override
    public List<String> prefixMatch(String prefix, int limit) {
        List<String> keys;
        indexLock.readLock().lock();
        try {
            keys = trie.getKeysWithPrefix(prefix, limit);
        } finally {
            indexLock.readLock().unlock();
        }
        return withoutExpired(keys);
    }

    @Override
    public List<String> range(String start, String end, int limit) {
        List<String> keys;
        indexLock.readLock().lock();
        try {
            keys = avlTree.range(start, end, limit);
        } finally {
            indexLock.readLock().unlock();
        }
        return withoutExpired(keys);
    }

    /**
     * Drops keys that have expired but were not yet removed by the cleaner thread,
     * so an expired key never shows up in PREFIX or RANGE results.
     * A page can therefore hold fewer than {@code limit} keys.
     */
    private List<String> withoutExpired(List<String> keys) {
        List<String> live = new ArrayList<>(keys.size());
        for (String key : keys) {
            if (getShard(key).exists(key)) live.add(key);
        }
        return live;
    }

    /**
     * Spawns a background daemon thread that periodically purges expired TTL keys.
     * The cleanup iterates over one shard at a time rather than freezing the entire system,
     * preventing catastrophic O(N) global GC-style pauses.
     */
    private void startEvictionThread() {
        Thread cleaner = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(5000);
                    long now = System.currentTimeMillis();

                    for (CacheShard shard : shards) {
                        List<String> evicted = shard.cleanExpiredKeys(now);
                        if (!evicted.isEmpty()) {
                            syncIndexes(evicted.toArray(new String[0]));
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
        cleaner.setDaemon(true);
        cleaner.start();
    }
}
