package ru.itmo.graphdb.replication;

import ru.itmo.graphdb.client.CommandExecutor;
import ru.itmo.graphdb.model.Edge;
import ru.itmo.graphdb.model.Metric;
import ru.itmo.graphdb.model.MetricRegistry;
import ru.itmo.graphdb.routing.PathFinder;
import ru.itmo.graphdb.sharding.ShardRouter;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Транслятор команд на Router для шардированного кластера с Master-Slave репликацией.
 */
public class ReplicatedRouterCommandTranslator implements CommandExecutor {

    private final ShardRouter router;
    private final Map<Integer, ShardReplicaGroup> replicaGroups;
    private final ReplicatedShardedGraphStorage storage;
    private final MetricRegistry metrics;
    private final PathFinder pathFinder;
    private String currentDbName = "default";

    public ReplicatedRouterCommandTranslator(ShardRouter router,
                                             Map<Integer, ShardReplicaGroup> replicaGroups,
                                             ReplicatedShardedGraphStorage storage,
                                             MetricRegistry metrics,
                                             PathFinder pathFinder) {
        this.router = Objects.requireNonNull(router, "router");
        this.replicaGroups = Objects.requireNonNull(replicaGroups, "replicaGroups");
        this.storage = Objects.requireNonNull(storage, "storage");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.pathFinder = Objects.requireNonNull(pathFinder, "pathFinder");
    }

    @Override
    public String execute(String line) {
        if (line == null || line.isBlank()) {
            return "ERROR: empty command";
        }
        String trimmed = line.trim();
        String[] parts = trimmed.split("\\s+");
        String command = parts[0].toUpperCase(Locale.ROOT);

        try {
            return switch (command) {
                case "CREATE_DB"     -> createDb(parts);
                case "READ_DB"       -> readDb(parts);
                case "SAVE_DB"       -> saveDb(parts);

                case "ADD_METRIC"    -> addMetric(parts, trimmed);
                case "DELETE_METRIC" -> deleteMetric(parts, trimmed);
                case "PRINT_METRICS" -> printMetrics();

                case "ADD_NODE"      -> writeForNode(parts, 2, parts.length > 1 ? parts[1] : "", trimmed);
                case "SET_PARAMETER" -> writeForNode(parts, 4, parts.length > 1 ? parts[1] : "", trimmed);
                case "DELETE_NODE"   -> deleteNode(parts);

                case "ADD_EDGE"      -> addEdge(parts);
                case "PRINT_EDGES"   -> readForNode(parts, 2, parts.length > 1 ? parts[1] : "", trimmed);
                case "DELETE_EDGE"   -> deleteEdge(parts, trimmed);

                case "PATH_EDGE"     -> pathEdge(parts);
                default              -> "ERROR: unknown command: " + command;
            };
        } catch (Exception e) {
            return "ERROR: " + e.getMessage();
        }
    }

    private String createDb(String[] parts) {
        requireArgs(parts, 2);
        String err = fanOutWrite("_CLEAR");
        if (err != null) return err;
        currentDbName = parts[1];
        return "OK: database '" + currentDbName + "' created";
    }

    private String saveDb(String[] parts) {
        requireArgs(parts, 2);
        for (ShardReplicaGroup group : replicaGroups.values()) {
            String resp = group.executeRead("SAVE_DB " + parts[1] + ".shard" + group.getShardId());
            if (resp.startsWith("ERROR:")) return resp;
        }
        return "OK: database saved to '" + parts[1] + "'";
    }

    private String readDb(String[] parts) {
        requireArgs(parts, 2);
        for (ShardReplicaGroup group : replicaGroups.values()) {
            String resp = group.executeWrite("READ_DB " + parts[1] + ".shard" + group.getShardId());
            if (resp.startsWith("ERROR:")) return resp;
        }
        currentDbName = parts[1];
        return "OK: database '" + currentDbName + "' loaded";
    }

    private String addMetric(String[] parts, String rawCmd) {
        requireArgs(parts, 2);
        String key = parts[1];
        String displayName = parts.length > 2 ? parts[2] : key;
        if (!metrics.addCustom(key, displayName)) {
            return "ERROR: metric '" + key + "' already exists";
        }
        String err = fanOutWrite(rawCmd);
        return err != null ? err : "OK: metric '" + key + "' added";
    }

    private String deleteMetric(String[] parts, String rawCmd) {
        requireArgs(parts, 2);
        String key = parts[1];
        if (!metrics.removeCustom(key)) {
            return "ERROR: cannot delete metric '" + key + "'";
        }
        String err = fanOutWrite(rawCmd);
        return err != null ? err : "OK: metric '" + key + "' deleted";
    }

    private String printMetrics() {
        List<Metric> all = metrics.all();
        if (all.isEmpty()) return "(no metrics)";
        return all.stream()
                .map(m -> m.key() + " (" + m.displayName() + ")")
                .collect(Collectors.joining("\n"));
    }

    private String deleteNode(String[] parts) {
        requireArgs(parts, 2);
        String nodeId = parts[1];
        String err = fanOutWrite("_DELETE_EDGES_TO " + nodeId);
        return err != null ? err : "OK: node '" + nodeId + "' deleted";
    }

    private String addEdge(String[] parts) {
        requireArgs(parts, 5);
        String srcId = parts[1];
        String dstId = parts[2];
        String metricKey = parts[3];
        double value = Double.parseDouble(parts[4]);

        if (metrics.find(metricKey).isEmpty()) {
            return "ERROR: metric not found: " + metricKey;
        }
        // Проверяем существование destination на его домашнем шарде (через Slave)
        if (storage.getNode(dstId) == null) {
            return "ERROR: destination node not found: " + dstId;
        }
        int srcShard = router.shardForNode(srcId);
        return replicaGroups.get(srcShard)
                .executeWrite("_ADD_EDGE_RAW " + srcId + " " + dstId + " " + metricKey + " " + value);
    }

    private String deleteEdge(String[] parts, String rawCmd) {
        requireArgs(parts, 2);
        String edgeId = parts[1];
        int arrow = edgeId.indexOf("->");
        if (arrow <= 0) {
            return "ERROR: invalid edge id: " + edgeId;
        }
        String srcId = edgeId.substring(0, arrow);
        return replicaGroups.get(router.shardForNode(srcId)).executeWrite(rawCmd);
    }

    private String pathEdge(String[] parts) {
        requireArgs(parts, 4);
        String sourceId = parts[1];
        String destinationId = parts[2];
        String metricKey = parts[3];

        Metric metric = metrics.find(metricKey)
                .orElseThrow(() -> new IllegalArgumentException("metric not found: " + metricKey));

        // PathFinder обращается к ReplicatedShardedGraphStorage -> чтение идёт со Slaves
        List<Edge> path = pathFinder.findShortestPath(storage, sourceId, destinationId, metric);
        if (path.isEmpty()) {
            return "No path from '" + sourceId + "' to '" + destinationId + "' by " + metricKey;
        }

        StringBuilder sb = new StringBuilder("Path by ").append(metricKey).append(":\n");
        double total = 0.0;
        for (Edge edge : path) {
            double weight = edge.getWeight(metric);
            total += weight;
            sb.append(edge.getSource().getId())
                    .append(" -> ")
                    .append(edge.getDestination().getId())
                    .append(" [").append(edge.getId()).append("] ")
                    .append(metricKey).append("=").append(weight).append("\n");
        }
        sb.append("Total: ").append(total);
        return sb.toString();
    }

    private String writeForNode(String[] parts, int minArgs, String nodeId, String rawCmd) {
        requireArgs(parts, minArgs);
        return replicaGroups.get(router.shardForNode(nodeId)).executeWrite(rawCmd);
    }

    private String readForNode(String[] parts, int minArgs, String nodeId, String rawCmd) {
        requireArgs(parts, minArgs);
        return replicaGroups.get(router.shardForNode(nodeId)).executeRead(rawCmd);
    }

    private String fanOutWrite(String cmd) {
        for (ShardReplicaGroup group : replicaGroups.values()) {
            String resp = group.executeWrite(cmd);
            if (resp.startsWith("ERROR:")) {
                return resp;
            }
        }
        return null;
    }

    private void requireArgs(String[] parts, int count) {
        if (parts.length < count) {
            throw new IllegalArgumentException("Command " + parts[0] + " requires " + (count - 1) + " argument(s)");
        }
    }
}

