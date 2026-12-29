package store;

import network.DatabaseServer;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Regression tests for the master-replica stream. The test plays the replica
 * itself: it sends SYNC, reads every command the master sends, and applies the
 * commands to its own store.
 */
public class ReplicationBugTest {

    private static Thread startServer(DatabaseServer server) throws InterruptedException {
        Thread thread = new Thread(server::start);
        thread.setDaemon(true);
        thread.start();
        Thread.sleep(300);
        return thread;
    }

    private static void send(DataOutputStream out, String... parts) throws IOException {
        out.writeInt(parts.length);
        for (String part : parts) out.writeUTF(part);
        out.flush();
    }

    private static String[] read(DataInputStream in) throws IOException {
        int n = in.readInt();
        String[] parts = new String[n];
        for (int i = 0; i < n; i++) parts[i] = in.readUTF();
        return parts;
    }

    /** Applies one replication command the same way a replica does. */
    private static void apply(KeyValueStore replica, String[] parts) {
        switch (parts[0]) {
            case "SET":
                replica.set(parts[1], parts[2]);
                break;
            case "SET_EX":
                replica.setEx(parts[1], parts[2], Integer.parseInt(parts[3]));
                break;
            case "SET_PX":
                replica.setExAt(parts[1], parts[2], System.currentTimeMillis() + Long.parseLong(parts[3]));
                break;
            case "INCR":
                replica.incr(parts[1]);
                break;
            case "DELETE":
                replica.delete(parts[1]);
                break;
            case "FLUSHALL":
                replica.flushAll();
                break;
            default:
                fail("unknown replication command " + parts[0]);
        }
    }

    /** Reads and applies commands until the master is quiet for the given time. */
    private static List<String[]> drain(Socket socket, DataInputStream in, KeyValueStore replica, int quietMs)
            throws IOException {
        List<String[]> received = new ArrayList<>();
        socket.setSoTimeout(quietMs);
        while (true) {
            try {
                String[] parts = read(in);
                received.add(parts);
                apply(replica, parts);
            } catch (SocketTimeoutException e) {
                return received;
            }
        }
    }

    /**
     * Bug 8: a key with less than one second left must be sent to the replica
     * with its expiry, not as a permanent SET.
     */
    @Test
    public void syncKeepsExpiryOfKeyWithLessThanOneSecondLeft() throws Exception {
        KeyValueStore master = new ShardedCacheStore(100, 4);
        master.setEx("short", "x", 1);
        Thread.sleep(150);
        startServer(new DatabaseServer(master, 9006));

        try (Socket socket = new Socket("localhost", 9006);
             DataOutputStream out = new DataOutputStream(socket.getOutputStream());
             DataInputStream in = new DataInputStream(socket.getInputStream())) {
            in.readUTF();
            send(out, "SYNC");
            List<String[]> received = drain(socket, in, new ShardedCacheStore(100, 4), 500);

            assertEquals(1, received.size());
            assertNotEquals("SET", received.get(0)[0], "key with an expiry was sent as a permanent SET");
        }
    }

    /**
     * Bug 9: an INCR that happens during the first sync must not be counted
     * twice on the replica. The store below runs a real INCR from another
     * client exactly while the snapshot is being sent.
     */
    @Test
    public void incrDuringSyncIsNotCountedTwice() throws Exception {
        ShardedCacheStore inner = new ShardedCacheStore(100, 4);
        inner.set("counter", "5");
        AtomicBoolean fired = new AtomicBoolean(false);
        final int port = 9007;

        KeyValueStore hooked = new ForwardingStore(inner) {
            private void incrementFromAnotherClient() {
                if (!fired.compareAndSet(false, true)) return;
                new Thread(() -> {
                    try (Socket client = new Socket("localhost", port);
                         DataOutputStream out = new DataOutputStream(client.getOutputStream());
                         DataInputStream in = new DataInputStream(client.getInputStream())) {
                        in.readUTF();
                        send(out, "INCR", "counter");
                        in.readUTF();
                    } catch (IOException ignored) {
                    }
                }).start();
                long deadline = System.currentTimeMillis() + 2000;
                while ("5".equals(inner.get("counter")) && System.currentTimeMillis() < deadline) {
                    Thread.onSpinWait();
                }
            }

            @Override
            public String get(String key) {
                incrementFromAnotherClient();
                return super.get(key);
            }

            @Override
            public Entry getEntry(String key) {
                incrementFromAnotherClient();
                return super.getEntry(key);
            }
        };
        startServer(new DatabaseServer(hooked, port));

        KeyValueStore replica = new ShardedCacheStore(100, 4);
        try (Socket socket = new Socket("localhost", port);
             DataOutputStream out = new DataOutputStream(socket.getOutputStream());
             DataInputStream in = new DataInputStream(socket.getInputStream())) {
            in.readUTF();
            send(out, "SYNC");
            drain(socket, in, replica, 1000);
        }
        assertEquals("6", inner.get("counter"));
        assertEquals("6", replica.get("counter"), "replica counted the INCR twice");
    }

    /**
     * Bug 9: writes to the same key from several clients must reach the replica
     * in the same order as they were applied on the master.
     */
    @Test
    public void replicaReceivesWritesToTheSameKeyInMasterOrder() throws Exception {
        KeyValueStore master = new ShardedCacheStore(100_000, 4);
        final int port = 9008;
        startServer(new DatabaseServer(master, port));

        KeyValueStore replica = new ShardedCacheStore(100_000, 4);
        try (Socket socket = new Socket("localhost", port);
             DataOutputStream out = new DataOutputStream(socket.getOutputStream());
             DataInputStream in = new DataInputStream(socket.getInputStream())) {
            in.readUTF();
            send(out, "SYNC");
            drain(socket, in, replica, 300);

            List<Thread> clients = new ArrayList<>();
            for (int c = 0; c < 8; c++) {
                final int id = c;
                Thread client = new Thread(() -> {
                    try (Socket s = new Socket("localhost", port);
                         DataOutputStream o = new DataOutputStream(s.getOutputStream());
                         DataInputStream i = new DataInputStream(s.getInputStream())) {
                        i.readUTF();
                        // Send everything without waiting, and walk the same keys as the other
                        // clients, so every key is written by 8 handler threads at the same time.
                        for (int n = 0; n < 1000; n++) {
                            send(o, "SET", "shared:" + n, "c" + id);
                            send(o, "INCR", "hits");
                        }
                        for (int n = 0; n < 2000; n++) i.readUTF();
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                });
                clients.add(client);
                client.start();
            }
            Thread reader = new Thread(() -> {
                try {
                    drain(socket, in, replica, 1500);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
            reader.start();
            for (Thread client : clients) client.join();
            reader.join();
        }
        assertEquals("8000", master.get("hits"));
        assertEquals(master.get("hits"), replica.get("hits"));
        int different = 0;
        for (int n = 0; n < 1000; n++) {
            if (!master.get("shared:" + n).equals(replica.get("shared:" + n))) different++;
        }
        assertEquals(0, different, "keys with a different value on the replica");
    }

    /**
     * Bug 9: a replica refuses write commands from clients, so it cannot
     * become different from the master.
     */
    @Test
    public void readOnlyReplicaRefusesClientWrites() throws Exception {
        KeyValueStore replicaStore = new ShardedCacheStore(100, 4);
        replicaStore.set("existing", "1");
        startServer(new DatabaseServer(replicaStore, 9009, true));

        try (Socket socket = new Socket("localhost", 9009);
             DataOutputStream out = new DataOutputStream(socket.getOutputStream());
             DataInputStream in = new DataInputStream(socket.getInputStream())) {
            in.readUTF();
            String[][] writes = {
                    {"SET", "a", "1"}, {"SET_EX", "a", "1", "10"}, {"DELETE", "existing"},
                    {"INCR", "existing"}, {"FLUSHALL"}, {"SYNC"}
            };
            for (String[] write : writes) {
                send(out, write);
                assertTrue(in.readUTF().startsWith("Error"), write[0] + " must be refused on a replica");
            }
            send(out, "GET", "existing");
            assertEquals("1", in.readUTF());
        }
        assertNull(replicaStore.get("a"));
        assertEquals("1", replicaStore.get("existing"));
    }
}
