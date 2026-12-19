package ru.itmo.graphdb.replication;

import ru.itmo.graphdb.model.DefaultMetric;
import ru.itmo.graphdb.model.Edge;
import ru.itmo.graphdb.model.Node;
import ru.itmo.graphdb.sharding.ShardRouter;
import ru.itmo.graphdb.storage.GraphStorage;

import java.util.*;
import java.util.stream.Collectors;

/**
 * Распределённое хранилище поверх реплицируемых шардов.
 * Чтение балансируется по Slave-нодам каждого шарда.
 */
public class ReplicatedShardedGraphStorage implements GraphStorage {

    private final ShardRouter router;
    private final Map<Integer, ShardReplicaGroup> groupsByShardId;

    public ReplicatedShardedGraphStorage(ShardRouter router,
                                         Map<Integer, ShardReplicaGroup> groupsByShardId) {
        this.router = Objects.requireNonNull(router, "router");
        this.groupsByShardId = Objects.requireNonNull(groupsByShardId, "groupsByShardId");
    }

    @Override
    public Node getNode(String id) {
        Objects.requireNonNull(id, "id");
        String resp = groupForNode(id).executeRead("_GET_NODE " + id);
        if (resp.startsWith("ERROR:")) {
            throw new RuntimeException("shard error on getNode(" + id + "): " + resp);
        }
        if ("NOT_FOUND".equals(resp)) {
            return null;
        }
        return parseNodeLine(resp);
    }

    @Override
    public Collection<Edge> getEdgesFrom(Node node) {
        Objects.requireNonNull(node, "node");
        String resp = groupForNode(node.getId()).executeRead("_GET_EDGES_FROM " + node.getId());
        if (resp.startsWith("ERROR:")) {
            throw new RuntimeException("shard error on getEdgesFrom(" + node.getId() + "): " + resp);
        }
        if ("NOT_FOUND".equals(resp) || "NO_EDGES".equals(resp)) {
            return Collections.emptyList();
        }
        return parseEdgeLines(resp, node);
    }

    @Override
    public Collection<Edge> getEdgesBetween(String sourceId, String destinationId) {
        Node source = getNode(sourceId);
        if (source == null) {
            return Collections.emptyList();
        }
        return getEdgesFrom(source).stream()
                .filter(e -> e.getDestination().getId().equals(destinationId))
                .collect(Collectors.toList());
    }

    // Мутирующие методы не поддерживаются — запись идёт через ReplicatedRouterCommandTranslator
    @Override public void addNode(Node node) { throw unsupported("addNode"); }
    @Override public void addEdge(Edge edge) { throw unsupported("addEdge"); }
    @Override public boolean deleteNode(String id) { throw unsupported("deleteNode"); }
    @Override public boolean deleteEdge(String id) { throw unsupported("deleteEdge"); }
    @Override public Edge getEdge(String id) { throw unsupported("getEdge"); }
    @Override public Collection<Node> getAllNodes() { throw unsupported("getAllNodes"); }
    @Override public Collection<Edge> getSortedEdgesFrom(Node node, DefaultMetric metric) { throw unsupported("getSortedEdgesFrom"); }
    @Override public void clear() { throw unsupported("clear"); }
    @Override public boolean saveToFile(String filePath) { throw unsupported("saveToFile"); }
    @Override public boolean loadFromFile(String filePath) { throw unsupported("loadFromFile"); }

    private ShardReplicaGroup groupForNode(String nodeId) {
        return groupsByShardId.get(router.shardForNode(nodeId));
    }

    private static UnsupportedOperationException unsupported(String op) {
        return new UnsupportedOperationException("ReplicatedShardedGraphStorage." + op + " is not supported");
    }

    private static Node parseNodeLine(String line) {
        String[] parts = line.split("\t", -1);
        if (parts.length < 2 || !"NODE".equals(parts[0])) {
            throw new IllegalStateException("Malformed NODE line from shard: " + line);
        }
        Node node = new Node(parts[1]);
        if (parts.length > 2 && !parts[2].isEmpty()) {
            for (String token : parts[2].split(";")) {
                int eq = token.indexOf('=');
                if (eq > 0) {
                    node.setAttribute(token.substring(0, eq), token.substring(eq + 1));
                }
            }
        }
        return node;
    }

    private static Collection<Edge> parseEdgeLines(String multiline, Node source) {
        List<Edge> result = new ArrayList<>();
        Map<String, Node> destinationStubs = new HashMap<>();
        for (String line : multiline.split("\n")) {
            if (line.isEmpty()) continue;
            String[] parts = line.split("\t", -1);
            if (parts.length < 5 || !"EDGE".equals(parts[0])) {
                throw new IllegalStateException("Malformed EDGE line from shard: " + line);
            }
            Node dst = destinationStubs.computeIfAbsent(parts[3], Node::new);
            result.add(new Edge(parts[1], source, dst, parseWeights(parts[4])));
        }
        return result;
    }

    private static Map<String, Double> parseWeights(String text) {
        Map<String, Double> weights = new LinkedHashMap<>();
        if (text.isEmpty()) return weights;
        for (String token : text.split(";")) {
            int eq = token.indexOf('=');
            if (eq > 0) {
                weights.put(token.substring(0, eq), Double.parseDouble(token.substring(eq + 1)));
            }
        }
        return weights;
    }
}

