package store;

import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A decorator for KeyValueStore that adds an asynchronous Write-Ahead Log (WAL).
 *
 * <p><b>Durability trade-off:</b> a write is applied in memory, put in a queue and acknowledged
 * at once. A background flusher thread writes the queue to disk in batches. A normal
 * {@link #close()} saves everything; a crash (power loss, kill -9) can lose the writes that were
 * still in the queue or in the OS cache.</p>
 *
 * <p><b>Log entries are results, not actions.</b> Every entry is SET, SET_AT (value with an
 * absolute expiry time), DELETE or FLUSHALL. INCR is logged as the SET of its result. Replaying
 * the same entry twice therefore gives the same state.</p>
 *
 * <p><b>Same order as memory.</b> A write changes memory and enters the queue while holding a lock
 * for its key (one of {@value #STRIPES} striped locks), so for every key the log order is the
 * memory order. Writes to keys in different stripes do not wait for each other.</p>
 *
 * <p><b>Compaction.</b> When the log has grown to twice its size after the last compaction (and at
 * least {@value #COMPACTION_THRESHOLD} entries), a background thread writes a snapshot to a
 * temporary file. Meanwhile the flusher keeps writing to the old log and also keeps a copy of
 * every entry it writes. When the snapshot is done, those entries are appended to the temporary
 * file, which then replaces the log. No write is lost, and if compaction fails the old log is
 * still complete.</p>
 */
public class WalDecorator implements KeyValueStore, AutoCloseable {

    static final int COMPACTION_THRESHOLD = 10000;
    private static final int STRIPES = 64;

    /** {@link DataOutputStream#writeUTF} cannot write strings longer than this (in modified UTF-8 bytes). */
    static final int MAX_STRING_BYTES = 65535;

    private final KeyValueStore innerStore;
    private final String logFilePath;
    private final Lock[] stripes = new Lock[STRIPES];
    private final BlockingQueue<String[]> writeQueue = new LinkedBlockingQueue<>();
    private final Thread flusherThread;

    /** Guards outStream, compactionTail and the entry counters. */
    private final Lock fileLock = new ReentrantLock();
    private DataOutputStream outStream;
    private FileOutputStream outFile;
    private long logEntries;
    private long logEntriesAfterLastCompaction;
    private List<String[]> compactionTail; // non-null while a compaction is running

    private volatile Thread compactionThread;
    private volatile boolean isRunning = true;
    private volatile IOException failure;
    private final AtomicInteger compactionCount = new AtomicInteger(0);

    /**
     * Wraps an existing KeyValueStore with a WAL and starts the background flusher thread.
     *
     * @param innerStore  The underlying in-memory storage engine.
     * @param logFilePath The path to the log file on disk.
     * @throws UncheckedIOException if the log file cannot be opened.
     */
    public WalDecorator(KeyValueStore innerStore, String logFilePath) {
        this.innerStore = innerStore;
        this.logFilePath = logFilePath;
        for (int i = 0; i < STRIPES; i++) stripes[i] = new ReentrantLock();

        try {
            openLog();
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot open WAL file " + logFilePath, e);
        }

        this.flusherThread = new Thread(this::runFlusher, "wal-flusher");
        this.flusherThread.setDaemon(true);
        this.flusherThread.start();
    }

    // ------------------------------------------------------------------ write path

    @Override
    public void set(String key, String value) {
        Lock lock = stripeFor(key);
        lock.lock();
        try {
            checkWritable(key, value);
            innerStore.set(key, value);
            writeQueue.offer(new String[]{"SET", key, value});
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void setEx(String key, String value, int seconds) {
        setExAt(key, value, System.currentTimeMillis() + seconds * 1000L);
    }

    @Override
    public void setExAt(String key, String value, long expireAtMillis) {
        Lock lock = stripeFor(key);
        lock.lock();
        try {
            checkWritable(key, value);
            innerStore.setExAt(key, value, expireAtMillis);
            writeQueue.offer(new String[]{"SET_AT", key, value, String.valueOf(expireAtMillis)});
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean delete(String key) {
        Lock lock = stripeFor(key);
        lock.lock();
        try {
            checkWritable(key, "");
            boolean deleted = innerStore.delete(key);
            if (deleted) writeQueue.offer(new String[]{"DELETE", key});
            return deleted;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Long incr(String key) {
        Lock lock = stripeFor(key);
        lock.lock();
        try {
            checkWritable(key, "");
            Long value = innerStore.incr(key);
            // Log the result (with the key's expiry), never the action: replaying it twice is harmless.
            writeQueue.offer(stateOf(key, innerStore.getEntry(key)));
            return value;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void flushAll() {
        for (Lock lock : stripes) lock.lock();
        try {
            checkWritable("", "");
            innerStore.flushAll();
            writeQueue.offer(new String[]{"FLUSHALL"});
        } finally {
            for (int i = STRIPES - 1; i >= 0; i--) stripes[i].unlock();
        }
    }

    private Lock stripeFor(String key) {
        return stripes[(key.hashCode() & 0x7fffffff) % STRIPES];
    }

    /** The log entry that recreates the current state of a key. */
    private static String[] stateOf(String key, Entry entry) {
        if (entry == null) return new String[]{"DELETE", key};
        if (entry.expireAt == 0) return new String[]{"SET", key, entry.value};
        return new String[]{"SET_AT", key, entry.value, String.valueOf(entry.expireAt)};
    }

    /**
     * Refuses a write that could not be saved, before it changes memory.
     * Called while holding the key's stripe lock.
     */
    private void checkWritable(String key, String value) {
        if (!isRunning) {
            throw new IllegalStateException("WAL is closed");
        }
        IOException error = failure;
        if (error != null) {
            throw new IllegalStateException("WAL disk error, writes are refused: " + error.getMessage(), error);
        }
        if (utfLength(key) > MAX_STRING_BYTES) {
            throw new IllegalArgumentException("Key is too long: the limit is " + MAX_STRING_BYTES + " bytes");
        }
        if (utfLength(value) > MAX_STRING_BYTES) {
            throw new IllegalArgumentException("Value is too long: the limit is " + MAX_STRING_BYTES + " bytes");
        }
    }

    /** Length of a string in the modified UTF-8 encoding used by writeUTF. */
    static int utfLength(String s) {
        int bytes = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c >= 0x0001 && c <= 0x007F) bytes += 1;
            else if (c <= 0x07FF) bytes += 2;
            else bytes += 3;
        }
        return bytes;
    }

    // ------------------------------------------------------------------ flusher

    private void runFlusher() {
        while (isRunning || !writeQueue.isEmpty()) {
            String[] entry;
            try {
                entry = writeQueue.poll(100, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                continue; // only close() stops the flusher
            }
            if (entry == null) continue;

            if (failure != null) {
                continue; // the error was already reported; writes are refused from now on
            }
            try {
                if (appendToLog(entry)) startCompaction();
            } catch (IOException e) {
                failure = e;
                System.err.println("WAL disk error, new writes will be refused: " + e.getMessage());
            }
        }
    }

    /**
     * Writes one entry to the active log.
     *
     * @return true if a compaction should start now.
     */
    private boolean appendToLog(String[] entry) throws IOException {
        fileLock.lock();
        try {
            if (outStream == null) throw new IOException("the log file is not open");
            writeEntry(outStream, entry);
            if (compactionTail != null) compactionTail.add(entry);
            logEntries++;
            if (writeQueue.isEmpty()) outStream.flush();

            long limit = Math.max(COMPACTION_THRESHOLD, 2 * logEntriesAfterLastCompaction);
            if (compactionTail == null && logEntries >= limit) {
                // From here on every entry is also kept in memory, for the end of the new log.
                compactionTail = new ArrayList<>();
                return true;
            }
            return false;
        } finally {
            fileLock.unlock();
        }
    }

    private static void writeEntry(DataOutputStream out, String[] entry) throws IOException {
        out.writeInt(entry.length);
        for (String part : entry) out.writeUTF(part);
    }

    // ------------------------------------------------------------------ compaction

    private void startCompaction() {
        Thread thread = new Thread(this::compact, "wal-compaction");
        thread.setDaemon(true);
        compactionThread = thread;
        thread.start();
    }

    private void compact() {
        File tempFile = new File(logFilePath + ".tmp");
        try (FileOutputStream tempFileOut = new FileOutputStream(tempFile, false);
             DataOutputStream tempOut = new DataOutputStream(new BufferedOutputStream(tempFileOut))) {

            long snapshotEntries = 0;
            for (String key : innerStore.getAllKeys()) {
                Entry entry = innerStore.getEntry(key);
                if (entry == null) continue;
                writeEntry(tempOut, stateOf(key, entry));
                snapshotEntries++;
            }

            fileLock.lock();
            try {
                // Everything the flusher wrote since the compaction started goes after the snapshot.
                for (String[] entry : compactionTail) writeEntry(tempOut, entry);
                tempOut.flush();
                tempFileOut.getFD().sync();
                tempOut.close(); // Windows cannot move a file that is still open
                long newLogEntries = snapshotEntries + compactionTail.size();

                closeLog();
                try {
                    replaceLog(tempFile);
                } finally {
                    openLog();
                }
                logEntries = newLogEntries;
                logEntriesAfterLastCompaction = newLogEntries;
                compactionCount.incrementAndGet();
            } finally {
                compactionTail = null;
                fileLock.unlock();
            }
        } catch (IOException e) {
            System.err.println("WAL compaction failed, the old log is kept: " + e.getMessage());
            fileLock.lock();
            try {
                compactionTail = null;
                if (outStream == null) failure = e;
            } finally {
                fileLock.unlock();
            }
            tempFile.delete();
        }
    }

    private void replaceLog(File tempFile) throws IOException {
        try {
            Files.move(tempFile.toPath(), new File(logFilePath).toPath(),
                    StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tempFile.toPath(), new File(logFilePath).toPath(), StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private void openLog() throws IOException {
        outFile = new FileOutputStream(logFilePath, true);
        outStream = new DataOutputStream(new BufferedOutputStream(outFile));
    }

    private void closeLog() throws IOException {
        if (outStream != null) {
            DataOutputStream stream = outStream;
            outStream = null;
            outFile = null;
            stream.close();
        }
    }

    /** Number of finished compactions, for tests. */
    int getCompactionCount() {
        return compactionCount.get();
    }

    // ------------------------------------------------------------------ replay

    /**
     * Reads the log file and replays it into the inner store, to rebuild the state after a
     * restart. Must be called before the first write. A record that was cut in the middle by a
     * crash is removed from the end of the file, so new entries are not appended after garbage.
     *
     * <p>Old log files are still accepted: their SET_EX (relative seconds) and INCR entries are
     * replayed the old way. The first compaction rewrites them in the new format.</p>
     */
    public void replayLog() {
        File file = new File(logFilePath);
        if (!file.exists()) return;

        long validBytes = 0;
        long entries = 0;
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(file)))) {
            while (true) {
                String[] parts;
                long size;
                try {
                    int numArgs = in.readInt();
                    if (numArgs < 0 || numArgs > 16) break; // not a valid record
                    parts = new String[numArgs];
                    size = 4;
                    for (int i = 0; i < numArgs; i++) {
                        parts[i] = in.readUTF();
                        size += 2 + utfLength(parts[i]);
                    }
                } catch (EOFException | UTFDataFormatException e) {
                    break; // a record cut by a crash
                }
                try {
                    apply(parts);
                } catch (NumberFormatException e) {
                    System.err.println("WAL: skipping an entry with a bad number: " + e.getMessage());
                }
                validBytes += size;
                entries++;
            }
        } catch (IOException e) {
            System.err.println("Error during WAL replay: " + e.getMessage());
            return;
        }

        fileLock.lock();
        try {
            logEntries = entries;
            if (validBytes < file.length()) {
                System.err.println("WAL: removing an incomplete record at the end of " + logFilePath);
                closeLog();
                try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.WRITE)) {
                    channel.truncate(validBytes);
                }
                openLog();
            }
        } catch (IOException e) {
            failure = e;
            System.err.println("WAL: cannot repair the log, writes will be refused: " + e.getMessage());
        } finally {
            fileLock.unlock();
        }
    }

    private void apply(String[] parts) {
        if (parts.length == 0) return;
        String command = parts[0].toUpperCase();

        if (command.equals("SET") && parts.length == 3) {
            innerStore.set(parts[1], parts[2]);
        } else if (command.equals("SET_AT") && parts.length == 4) {
            long expireAt = Long.parseLong(parts[3]);
            if (expireAt > System.currentTimeMillis()) {
                innerStore.setExAt(parts[1], parts[2], expireAt);
            } else {
                innerStore.delete(parts[1]); // expired while the server was down
            }
        } else if (command.equals("SET_EX") && parts.length == 4) {
            innerStore.setEx(parts[1], parts[2], Integer.parseInt(parts[3])); // old log format
        } else if (command.equals("DELETE") && parts.length == 2) {
            innerStore.delete(parts[1]);
        } else if (command.equals("INCR") && parts.length == 2) {
            innerStore.incr(parts[1]); // old log format
        } else if (command.equals("FLUSHALL")) {
            innerStore.flushAll();
        }
    }

    // ------------------------------------------------------------------ reads

    @Override
    public boolean exists(String key) {
        return innerStore.exists(key);
    }

    @Override
    public long ttl(String key) {
        return innerStore.ttl(key);
    }

    @Override
    public String get(String key) {
        return innerStore.get(key);
    }

    @Override
    public Entry getEntry(String key) {
        return innerStore.getEntry(key);
    }

    @Override
    public List<String> getAllKeys() {
        return innerStore.getAllKeys();
    }

    @Override
    public List<String> prefixMatch(String prefix, int limit) {
        return innerStore.prefixMatch(prefix, limit);
    }

    @Override
    public List<String> range(String start, String end, int limit) {
        return innerStore.range(start, end, limit);
    }

    // ------------------------------------------------------------------ shutdown

    /**
     * Stops accepting writes, waits until every queued entry and any running compaction are on
     * disk, then closes the file. Safe to call more than once.
     */
    @Override
    public void close() {
        // Taking every stripe lock waits for writes that are in progress, so none is lost.
        for (Lock lock : stripes) lock.lock();
        isRunning = false;
        for (int i = STRIPES - 1; i >= 0; i--) stripes[i].unlock();
        try {
            flusherThread.join();
            Thread compaction = compactionThread;
            if (compaction != null) compaction.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        fileLock.lock();
        try {
            if (outStream != null) {
                outStream.flush();
                outFile.getFD().sync();
            }
            closeLog();
        } catch (IOException e) {
            System.err.println("Error closing WAL: " + e.getMessage());
        } finally {
            fileLock.unlock();
        }
    }
}
