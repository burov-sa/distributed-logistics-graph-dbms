package ru.itmo.graphdb.replication;

import ru.itmo.graphdb.client.CommandExecutor;
import ru.itmo.graphdb.model.MetricRegistry;
import ru.itmo.graphdb.routing.PathFinder;
import ru.itmo.graphdb.sharding.ShardCommandTranslator;
import ru.itmo.graphdb.storage.GraphStorage;

import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Исполнитель команд реплицируемого шарда (Master или Slave).
 */
public class ReplicatedShardCommandTranslator implements CommandExecutor {

    private static final Set<String> WRITE_COMMANDS = Set.of(
            "CREATE_DB", "READ_DB",
            "ADD_METRIC", "DELETE_METRIC",
            "ADD_NODE", "SET_PARAMETER", "DELETE_NODE",
            "ADD_EDGE", "DELETE_EDGE",
            "_ADD_EDGE_RAW", "_DELETE_EDGES_TO", "_CLEAR"
    );

    private final ShardCommandTranslator delegate;
    private final ReplicationLog log;
    private final AtomicReference<NodeRole> role;
    private final AtomicLong appliedSeq;
    private volatile Runnable onPromoteCallback;

    public ReplicatedShardCommandTranslator(GraphStorage storage,
                                            MetricRegistry metrics,
                                            PathFinder pathFinder,
                                            int shardId,
                                            NodeRole initialRole,
                                            ReplicationLog sharedLog,
                                            AtomicLong sharedAppliedSeq) {
        this.delegate = new ShardCommandTranslator(storage, metrics, pathFinder, shardId);
        this.log = sharedLog;
        this.role = new AtomicReference<>(initialRole);
        this.appliedSeq = sharedAppliedSeq;
    }

    public void setOnPromoteCallback(Runnable onPromoteCallback) {
        this.onPromoteCallback = onPromoteCallback;
    }

    public NodeRole getRole() {
        return role.get();
    }

    public long getAppliedSeq() {
        return appliedSeq.get();
    }

    @Override
    public String execute(String line) {
        if (line == null || line.isBlank()) {
            return "ERROR: empty command";
        }
        String trimmed = line.trim();
        String[] parts = trimmed.split("\\s+");
        String rawCmd = parts[0];
        String normalizedCmd = rawCmd.startsWith("_") ? rawCmd : rawCmd.toUpperCase(Locale.ROOT);

        // Внутренние команды репликации
        if ("_REPL_POLL".equals(rawCmd)) {
            return handlePoll(parts);
        }
        if ("_REPL_STATUS".equals(rawCmd)) {
            long seq = (role.get() == NodeRole.MASTER) ? log.getLastSeq() : appliedSeq.get();
            return "ROLE=" + role.get() + " seq=" + seq;
        }
        if ("_PROMOTE".equals(rawCmd)) {
            return handlePromote();
        }

        // Защита от записи на Slave
        if (role.get() == NodeRole.SLAVE && WRITE_COMMANDS.contains(normalizedCmd)) {
            return "ERROR: read-only slave";
        }

        // Выполнение на Master
        String response = delegate.execute(trimmed);
        if (role.get() == NodeRole.MASTER
                && WRITE_COMMANDS.contains(normalizedCmd)
                && response.startsWith("OK:")) {
            ReplicationEntry entry = log.append(trimmed);
            appliedSeq.set(entry.seq());
        }
        return response;
    }

    /**
     * Применение записи из WAL на стороне Slave (вызывается ReplicaSyncWorker).
     */
    public synchronized void applyFromMaster(ReplicationEntry entry) {
        if (entry.seq() <= appliedSeq.get()) {
            return; // Уже применено (идемпотентность)
        }
        String resp = delegate.execute(entry.command());
        if (resp.startsWith("ERROR:")) {
            // Игнорируем повторное добавление узла при реконнекте
            if (!resp.contains("already exists")) {
                throw new IllegalStateException(
                        "Failed to apply replication entry " + entry + ": " + resp);
            }
        }
        appliedSeq.set(entry.seq());
    }

    private String handlePoll(String[] parts) {
        if (role.get() != NodeRole.MASTER) {
            return "ERROR: not a master";
        }
        if (parts.length < 2) {
            return "ERROR: _REPL_POLL requires afterSeq";
        }
        long afterSeq = Long.parseLong(parts[1]);
        List<ReplicationEntry> delta = log.getAfter(afterSeq);
        if (delta.isEmpty()) {
            return "UP_TO_DATE";
        }
        return delta.stream()
                .map(ReplicationEntry::asWireLine)
                .collect(Collectors.joining("\n"));
    }

    private synchronized String handlePromote() {
        if (role.get() == NodeRole.MASTER) {
            return "OK: already master seq=" + log.getLastSeq();
        }
        if (onPromoteCallback != null) {
            onPromoteCallback.run();
        }
        // Синхронизируем генератор seq с последним применённым номером
        while (log.getLastSeq() < appliedSeq.get()) {
            log.append("NOOP");
        }
        role.set(NodeRole.MASTER);
        return "OK: promoted seq=" + appliedSeq.get();
    }
}
