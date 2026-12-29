package network;

import store.Entry;
import store.KeyValueStore;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * TCP server that accepts client connections and routes commands to the underlying KeyValueStore.
 * Handles replication by broadcasting write operations to connected replica nodes.
 *
 * <p>Replication sends results, not actions: an INCR is sent as the SET of its new value, so a
 * replica that already has the value in its snapshot does not count it twice. A write and its
 * broadcast happen while holding a lock for the key (one of {@value #STRIPES} striped locks), so
 * replicas receive the writes to one key in the same order as the master applied them.</p>
 */
public class DatabaseServer {
    private static final int STRIPES = 64;

    private final KeyValueStore store;
    private final int port;
    private final boolean readOnly;
    private final List<DataOutputStream> replicas = new CopyOnWriteArrayList<>();
    private final ExecutorService threadPool = Executors.newFixedThreadPool(100);
    private final Lock[] writeStripes = new Lock[STRIPES];

    /**
     * Constructs a new DatabaseServer that accepts reads and writes.
     *
     * @param store The underlying KeyValueStore engine.
     * @param port  The port on which the server will listen for incoming connections.
     */
    public DatabaseServer(KeyValueStore store, int port) {
        this(store, port, false);
    }

    /**
     * Constructs a new DatabaseServer.
     *
     * @param store    The underlying KeyValueStore engine.
     * @param port     The port on which the server will listen for incoming connections.
     * @param readOnly True for a replica: write commands from clients are refused, so the
     *                 replica cannot become different from its master.
     */
    public DatabaseServer(KeyValueStore store, int port, boolean readOnly) {
        this.store = store;
        this.port = port;
        this.readOnly = readOnly;
        for (int i = 0; i < STRIPES; i++) writeStripes[i] = new ReentrantLock();
    }

    private Lock stripeFor(String key) {
        return writeStripes[(key.hashCode() & 0x7fffffff) % STRIPES];
    }

    /**
     * The replication command that recreates the current state of a key on a replica.
     * The expiry is sent as the remaining milliseconds, so the clocks of the two machines
     * do not need to agree.
     */
    static String[] stateOf(String key, Entry entry, long now) {
        if (entry == null) return new String[]{"DELETE", key};
        if (entry.expireAt == 0) return new String[]{"SET", key, entry.value};
        long remaining = entry.expireAt - now;
        if (remaining <= 0) return new String[]{"DELETE", key};
        return new String[]{"SET_PX", key, entry.value, String.valueOf(remaining)};
    }

    /**
     * Starts the server loop to accept incoming client connections.
     * Each connection is delegated to a dedicated worker thread from the pool.
     */
    public void start() {
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            System.out.println("Database server started on port " + port);

            while (true) {
                Socket clientSocket = serverSocket.accept();
                threadPool.submit(new ClientHandler(clientSocket, store, this));
            }
        } catch (IOException e) {
            System.err.println("Server error: " + e.getMessage());
        }
    }

    /**
     * Broadcasts a write command to all connected replica nodes.
     * Automatically removes replicas that are no longer reachable.
     *
     * @param commandParts The parsed command arguments to broadcast.
     */
    public void broadcastToReplicas(String[] commandParts) {
        for (DataOutputStream replicaOut : replicas) {
            try {
                synchronized (replicaOut) {
                    writeCommand(replicaOut, commandParts);
                    replicaOut.flush();
                }
            } catch (IOException e) {
                replicas.remove(replicaOut);
                System.err.println("[Replication] Replica disconnected and removed cleanly.");
            }
        }
    }

    /**
     * Runnable task responsible for handling an individual client or replica connection.
     * Parses the custom binary protocol and executes commands against the store.
     */
    private static class ClientHandler implements Runnable {
        private final Socket socket;
        private final KeyValueStore store;
        private final DatabaseServer server;

        /**
         * Constructs a new ClientHandler.
         *
         * @param socket The client connection socket.
         * @param store  The underlying KeyValueStore.
         * @param server The parent server instance for managing replication.
         */
        public ClientHandler(Socket socket, KeyValueStore store, DatabaseServer server) {
            this.socket = socket;
            this.store = store;
            this.server = server;
        }

        @Override
        public void run() {
            try (
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    DataOutputStream out = new DataOutputStream(socket.getOutputStream())
            ) {
                out.writeUTF("Connected to database!");

                while (true) {
                    int numArgs = in.readInt();
                    String[] parts = new String[numArgs];

                    for (int i = 0; i < numArgs; i++) {
                        parts[i] = in.readUTF();
                    }

                    if (parts.length == 0) continue;
                    String command = parts[0].toUpperCase();

                    switch (command) {
                        case "SYNC":
                            if (server.readOnly) {
                                out.writeUTF(READ_ONLY_ERROR);
                                break;
                            }
                            server.replicas.add(out);
                            System.out.println("[Replication] New Replica connected. Starting state transfer...");
                            List<String> keys = store.getAllKeys();
                            synchronized (out) {
                                for (String k : keys) {
                                    Entry entry = store.getEntry(k);
                                    if (entry == null) continue;
                                    String[] snapshotEntry = stateOf(k, entry, System.currentTimeMillis());
                                    if (snapshotEntry[0].equals("DELETE")) continue;
                                    writeCommand(out, snapshotEntry);
                                }
                                out.flush();
                            }
                            System.out.println("[Replication] Snapshot transfer complete.");
                            break;
                        case "SET":
                        case "SET_EX":
                        case "DELETE":
                        case "INCR":
                        case "FLUSHALL":
                            out.writeUTF(server.readOnly ? READ_ONLY_ERROR : executeWrite(command, parts));
                            break;
                        case "EXISTS":
                            if (parts.length == 2) out.writeUTF(store.exists(parts[1]) ? "(integer) 1" : "(integer) 0");
                            else out.writeUTF("Error: EXISTS <key>");
                            break;
                        case "TTL":
                            if (parts.length == 2) out.writeUTF("(integer) " + store.ttl(parts[1]));
                            else out.writeUTF("Error: TTL <key>");
                            break;
                        case "GET":
                            if (parts.length == 2) {
                                String value = store.get(parts[1]);
                                out.writeUTF(value != null ? value : "(nil)");
                            } else out.writeUTF("Error: GET <key>");
                            break;
                        case "PREFIX":
                            if (parts.length == 2) {
                                List<String> matches = store.prefixMatch(parts[1], 100);
                                out.writeUTF(matches.isEmpty() ? "(empty list)" : String.join(", ", matches));
                            } else out.writeUTF("Error: PREFIX <string>");
                            break;
                        case "RANGE":
                            if (parts.length == 3) {
                                List<String> rangeMatches = store.range(parts[1], parts[2], 100);
                                out.writeUTF(rangeMatches.isEmpty() ? "(empty list)" : String.join(", ", rangeMatches));
                            } else out.writeUTF("Error: RANGE <start> <end>");
                            break;
                        case "EXIT":
                        case "QUIT":
                            out.writeUTF("Disconnected.");
                            socket.close();
                            return;
                        default:
                            out.writeUTF("Error: Unknown command");
                    }
                }
            } catch (EOFException e) {
                // Clean client disconnect
            } catch (IOException e) {
                // Unexpected network drop
            }
        }

        /**
         * Runs one write command and sends its result to the replicas while holding the key's
         * stripe lock, so the replicas see the writes to a key in the master's order.
         *
         * @return The reply for the client.
         */
        private String executeWrite(String command, String[] parts) {
            try {
                switch (command) {
                    case "SET":
                        if (parts.length != 3) return "Error: SET <key> <value>";
                        return withKeyLock(parts[1], () -> {
                            store.set(parts[1], parts[2]);
                            server.broadcastToReplicas(new String[]{"SET", parts[1], parts[2]});
                            return "OK";
                        });
                    case "SET_EX":
                        if (parts.length != 4) return "Error: SET_EX <key> <value> <seconds>";
                        int seconds;
                        try {
                            seconds = Integer.parseInt(parts[3]);
                        } catch (NumberFormatException e) {
                            return "Error: Invalid time format";
                        }
                        return withKeyLock(parts[1], () -> {
                            store.setEx(parts[1], parts[2], seconds);
                            server.broadcastToReplicas(
                                    stateOf(parts[1], store.getEntry(parts[1]), System.currentTimeMillis()));
                            return "OK";
                        });
                    case "DELETE":
                        if (parts.length != 2) return "Error: DELETE <key>";
                        return withKeyLock(parts[1], () -> {
                            boolean deleted = store.delete(parts[1]);
                            if (deleted) server.broadcastToReplicas(new String[]{"DELETE", parts[1]});
                            return deleted ? "OK" : "(nil)";
                        });
                    case "INCR":
                        if (parts.length != 2) return "Error: INCR <key>";
                        return withKeyLock(parts[1], () -> {
                            Long value;
                            try {
                                value = store.incr(parts[1]);
                            } catch (NumberFormatException e) {
                                return "Error: Value is not an integer";
                            }
                            // Send the result, not the action, so it can never be counted twice.
                            server.broadcastToReplicas(
                                    stateOf(parts[1], store.getEntry(parts[1]), System.currentTimeMillis()));
                            return "(integer) " + value;
                        });
                    case "FLUSHALL":
                        for (Lock lock : server.writeStripes) lock.lock();
                        try {
                            store.flushAll();
                            server.broadcastToReplicas(new String[]{"FLUSHALL"});
                            return "OK";
                        } finally {
                            for (int i = STRIPES - 1; i >= 0; i--) server.writeStripes[i].unlock();
                        }
                    default:
                        return "Error: Unknown command";
                }
            } catch (IllegalArgumentException | IllegalStateException e) {
                // For example a value that is too long for the log, or a disk error in the WAL.
                return "Error: " + e.getMessage();
            }
        }

        private String withKeyLock(String key, java.util.function.Supplier<String> write) {
            Lock lock = server.stripeFor(key);
            lock.lock();
            try {
                return write.get();
            } finally {
                lock.unlock();
            }
        }
    }

    private static final String READ_ONLY_ERROR = "Error: READONLY this node is a replica, send writes to the master";

    private static void writeCommand(DataOutputStream out, String[] parts) throws IOException {
        out.writeInt(parts.length);
        for (String part : parts) {
            out.writeUTF(part);
        }
    }
}