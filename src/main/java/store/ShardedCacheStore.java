package store;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * A distributed in-memory storage engine implementing Lock Striping for high concurrency.
 * The data is divided into independent shards, so reads of different shards never wait for each other.
 * The secondary indexes (Trie and AVL Tree) are protected by one global ReadWriteLock, so every
 * write still passes through that one lock when it updates the indexes.
 *
 * <p>Each shard also has a write lock that is held across the change in the shard <em>and</em> the
 * matching index update. Without it, a SET and a DELETE of the same key (or the TTL cleaner) could
 * update the shard in one order and the indexes in the other, leaving the indexes out of step.</p>
 */
public class ShardedCacheStore implements KeyValueStore {

    private final CacheShard[] shards;
    private final Lock[] shardWriteLocks;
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
        this.shardWriteLocks = new Lock[numShards];

        int capacityPerShard = Math.max(1, totalCapacity / numShards);

        for (int i = 0; i < numShards; i++) {
            this.shards[i] = new CacheShard(capacityPerShard);
            this.shardWriteLocks[i] = new ReentrantLock();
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
        return shards[shardIndex(key)];
    }

    private int shardIndex(String key) {
        return Math.abs(key.hashCode() % numShards);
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
        write(key, value, 0);
    }

    @Override
    public void setEx(String key, String value, int seconds) {
        write(key, value, System.currentTimeMillis() + (seconds * 1000L));
    }

    @Override
    public void setExAt(String key, String value, long expireAtMillis) {
        write(key, value, expireAtMillis);
    }

    private void write(String key, String value, long expireAt) {
        int index = shardIndex(key);
        shardWriteLocks[index].lock();
        try {
            String evictedKey = shards[index].set(key, value, expireAt);
            updateIndexesOnWrite(key, evictedKey);
        } finally {
            shardWriteLocks[index].unlock();
        }
    }

    /**
     * Safely updates the secondary indexes after a write operation.
     *
     * @param newKey     The newly inserted or updated key.
     * @param evictedKey The key evicted by the LRU capacity policy, or null if no eviction occurred.
     */
    private void updateIndexesOnWrite(String newKey, String evictedKey) {
        indexLock.writeLock().lock();
        try {
            trie.insert(newKey);
            avlTree.insert(newKey);

            if (evictedKey != null) {
                trie.remove(evictedKey);
                avlTree.delete(evictedKey);
            }
        } finally {
            indexLock.writeLock().unlock();
        }
    }

    @Override
    public boolean delete(String key) {
        int index = shardIndex(key);
        shardWriteLocks[index].lock();
        try {
            boolean deleted = shards[index].delete(key);
            if (deleted) {
                indexLock.writeLock().lock();
                try {
                    trie.remove(key);
                    avlTree.delete(key);
                } finally {
                    indexLock.writeLock().unlock();
                }
            }
            return deleted;
        } finally {
            shardWriteLocks[index].unlock();
        }
    }

    @Override
    public boolean exists(String key) {
        return getShard(key).exists(key);
    }

    @Override
    public Long incr(String key) {
        int index = shardIndex(key);
        shardWriteLocks[index].lock();
        try {
            CacheShard shard = shards[index];
            boolean existsBefore = shard.exists(key);
            Long val = shard.incr(key);

            if (!existsBefore) {
                indexLock.writeLock().lock();
                try {
                    trie.insert(key);
                    avlTree.insert(key);
                } finally {
                    indexLock.writeLock().unlock();
                }
            }
            return val;
        } finally {
            shardWriteLocks[index].unlock();
        }
    }

    @Override
    public long ttl(String key) {
        return getShard(key).ttl(key);
    }

    @Override
    public void flushAll() {
        for (Lock lock : shardWriteLocks) lock.lock();
        try {
            for (CacheShard shard : shards) {
                shard.clear();
            }

            indexLock.writeLock().lock();
            try {
                trie.clear();
                avlTree.clear();
            } finally {
                indexLock.writeLock().unlock();
            }
        } finally {
            for (int i = shardWriteLocks.length - 1; i >= 0; i--) shardWriteLocks[i].unlock();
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

                    for (int i = 0; i < numShards; i++) {
                        shardWriteLocks[i].lock();
                        try {
                            List<String> evicted = shards[i].cleanExpiredKeys(now);

                            if (!evicted.isEmpty()) {
                                indexLock.writeLock().lock();
                                try {
                                    for (String key : evicted) {
                                        trie.remove(key);
                                        avlTree.delete(key);
                                    }
                                } finally {
                                    indexLock.writeLock().unlock();
                                }
                            }
                        } finally {
                            shardWriteLocks[i].unlock();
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