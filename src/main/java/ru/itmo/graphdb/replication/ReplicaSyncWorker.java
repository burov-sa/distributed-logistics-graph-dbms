package ru.itmo.graphdb.replication;

import ru.itmo.graphdb.client.GraphDBClient;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Фоновый поток синхронизации Slave -> Master.
 * Фоновый поток на Slave, который опрашивает Master и накатывает WAL
 */
public class ReplicaSyncWorker implements AutoCloseable {

    private final GraphDBClient masterClient;
    private final ReplicatedShardCommandTranslator slaveTranslator;
    private final long pollIntervalMs;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread workerThread;

    public ReplicaSyncWorker(String masterHost,
                             int masterPort,
                             ReplicatedShardCommandTranslator slaveTranslator,
                             long pollIntervalMs) {
        this.masterClient = new GraphDBClient(masterHost, masterPort, 500, 1000);
        this.slaveTranslator = slaveTranslator;
        this.pollIntervalMs = pollIntervalMs;
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        workerThread = new Thread(this::pollLoop, "replica-sync-worker");
        workerThread.setDaemon(true);
        workerThread.start();
    }

    private void pollLoop() {
        while (running.get() && slaveTranslator.getRole() == NodeRole.SLAVE) {
            try {
                syncOnce();
                Thread.sleep(pollIntervalMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception ignored) {
                // Master временно недоступен — ждём следующей итерации или промоушена
                try {
                    Thread.sleep(pollIntervalMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    /** Принудительный один шаг синхронизации (полезно в тестах без sleep). */
    public void syncOnce() {
        if (slaveTranslator.getRole() != NodeRole.SLAVE) {
            return;
        }
        long currentSeq = slaveTranslator.getAppliedSeq();
        String resp = masterClient.execute("_REPL_POLL " + currentSeq);
        if (resp.startsWith("ERROR:") || "UP_TO_DATE".equals(resp) || resp.isBlank()) {
            return;
        }
        for (String line : resp.split("\n")) {
            if (!line.isBlank()) {
                ReplicationEntry entry = ReplicationEntry.fromWireLine(line);
                slaveTranslator.applyFromMaster(entry);
            }
        }
    }

    @Override
    public void close() {
        running.set(false);
        if (workerThread != null) {
            workerThread.interrupt();
        }
        masterClient.close();
    }
}
