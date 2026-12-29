package store;

/**
 * An immutable copy of one stored value and its expiry time, read in one step.
 * Used when the whole state must be copied (log compaction, replica sync), so
 * the value and the expiry always belong to the same version of the key.
 */
public final class Entry {

    /** The stored value. */
    public final String value;

    /**
     * Absolute epoch time in milliseconds when the key expires,
     * or 0 if the key never expires.
     */
    public final long expireAt;

    /**
     * @param value    The stored value.
     * @param expireAt Absolute expiry time in milliseconds, or 0 for no expiry.
     */
    public Entry(String value, long expireAt) {
        this.value = value;
        this.expireAt = expireAt;
    }
}
