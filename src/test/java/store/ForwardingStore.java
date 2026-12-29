package store;

import java.util.List;

/**
 * Test helper: passes every call to another store. A test overrides one method
 * to run code at an exact moment (for example in the middle of a replica sync).
 */
class ForwardingStore implements KeyValueStore {

    private final KeyValueStore inner;

    ForwardingStore(KeyValueStore inner) {
        this.inner = inner;
    }

    @Override public void set(String key, String value) { inner.set(key, value); }
    @Override public void setEx(String key, String value, int seconds) { inner.setEx(key, value, seconds); }
    @Override public void setExAt(String key, String value, long expireAtMillis) { inner.setExAt(key, value, expireAtMillis); }
    @Override public Entry getEntry(String key) { return inner.getEntry(key); }
    @Override public String get(String key) { return inner.get(key); }
    @Override public boolean delete(String key) { return inner.delete(key); }
    @Override public boolean exists(String key) { return inner.exists(key); }
    @Override public Long incr(String key) { return inner.incr(key); }
    @Override public long ttl(String key) { return inner.ttl(key); }
    @Override public void flushAll() { inner.flushAll(); }
    @Override public List<String> getAllKeys() { return inner.getAllKeys(); }
    @Override public List<String> prefixMatch(String prefix, int limit) { return inner.prefixMatch(prefix, limit); }
    @Override public List<String> range(String start, String end, int limit) { return inner.range(start, end, limit); }
}
