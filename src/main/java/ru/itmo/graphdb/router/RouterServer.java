package ru.itmo.graphdb.router;

import ru.itmo.graphdb.client.GraphDBClient;
import ru.itmo.graphdb.model.MetricRegistry;
import ru.itmo.graphdb.network.DBServer;
import ru.itmo.graphdb.replication.ReplicatedRouterCommandTranslator;
import ru.itmo.graphdb.replication.ReplicatedShardedGraphStorage;
import ru.itmo.graphdb.replication.ShardReplicaGroup;
import ru.itmo.graphdb.routing.PathFinder;
import ru.itmo.graphdb.routing.SimpleDijkstraPathFinder;
import ru.itmo.graphdb.sharding.ShardEndpoint;
import ru.itmo.graphdb.sharding.ShardRouter;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.CountDownLatch;

/**
 * Router-нода: единственная точка входа для клиентов.
 *
 * <p>Композиция:
 * <ul>
 *   <li>{@link DBServer} — сетевой слой (accept-loop, пул, push),</li>
 *   <li>{@link ShardRouter} — раскладка узлов по шардам,</li>
 *   <li>по одному {@link GraphDBClient} на шард — для команд вида
 *       {@code ADD_NODE}/{@code _ADD_EDGE_RAW}/…,</li>
 *   <li>{@link ShardedGraphStorage} — «распределённый» {@code GraphStorage}
 *       для {@link PathFinder},</li>
 *   <li>{@link MetricRegistry} и {@link PathFinder} — Router-локальные
 *       (метрики синхронизируются на шарды через fan-out в
 *       {@link RouterCommandTranslator}).</li>
 * </ul>
 *
 * <p><b>Push на коннект.</b> При подключении клиента Router отправляет
 * push {@code SHARD_MAP <id>=<host>:<port>;…} через
 * {@code DBServer.setOnClientConnected}. Используется тот же механизм,
 * что будет использоваться для событий репликации (этап 4).
 *
 * <p><b>Топология фиксирована на старте.</b> Динамическое добавление/удаление
 * шардов (rebalancing, consistent hashing) — future work; после изменения
 * топологии потребовался бы broadcast нового {@code SHARD_MAP} уже
 * подключённым клиентам (инфраструктура push для этого готова).
 */
public class RouterServer implements AutoCloseable {

    private final ShardRouter router;
    private final Map<Integer, ShardReplicaGroup> replicaGroups;
    private final DBServer server;

    public RouterServer(Map<Integer, List<ShardEndpoint>> shardTopologies) {
        List<ShardEndpoint> primaryEndpoints = new ArrayList<>();
        for (var entry : shardTopologies.entrySet()) {
            if (entry.getValue().isEmpty()) {
                throw new IllegalArgumentException("Empty endpoints for shard " + entry.getKey());
            }
            primaryEndpoints.add(entry.getValue().get(0));
        }

        this.router = new ShardRouter(primaryEndpoints);
        this.replicaGroups = new LinkedHashMap<>();

        MetricRegistry metrics = new MetricRegistry();
        PathFinder pathFinder = new SimpleDijkstraPathFinder();
        ReplicatedShardedGraphStorage storage = new ReplicatedShardedGraphStorage(router, replicaGroups);

        this.server = new DBServer(() -> new ReplicatedRouterCommandTranslator(
                router, replicaGroups, storage, metrics, pathFinder
        ));

        for (var entry : shardTopologies.entrySet()) {
            int shardId = entry.getKey();
            List<ShardEndpoint> nodes = entry.getValue();
            ShardEndpoint master = nodes.get(0);
            List<ShardEndpoint> slaves = nodes.subList(1, nodes.size());

            replicaGroups.put(shardId, new ShardReplicaGroup(
                    shardId, master, slaves, server::broadcastPush
            ));
        }

        this.server.setOnClientConnected(
                handler -> handler.sendPush(router.topologyAsText())
        );
    }

    public RouterServer(ShardRouter router) {
        this(toSingleNodeTopologies(router));
    }

    private static Map<Integer, List<ShardEndpoint>> toSingleNodeTopologies(ShardRouter router) {
        Map<Integer, List<ShardEndpoint>> map = new LinkedHashMap<>();
        for (ShardEndpoint ep : router.allShards()) {
            map.put(ep.shardId(), List.of(ep));
        }
        return map;
    }
    public void start(int port) throws IOException {
        server.start(port);
        System.out.println("[router] " + router.topologyAsText());
    }

    public void stop() { server.stop(); }
    public int getPort() { return server.getPort(); }
    public boolean isRunning() { return server.isRunning(); }

    @Override
    public void close() {
        server.stop();
        for (ShardReplicaGroup g : replicaGroups.values()) {
            g.close();
        }
    }

    /**
     * Пример запуска с репликацией:
     * java ... RouterServer --port 5555 \
     *     --shard 0=localhost:7000,localhost:7001 \
     *     --shard 1=localhost:7010,localhost:7011
     */
    public static void main(String[] args) throws IOException {
        int port = 5555;
        Map<Integer, List<ShardEndpoint>> topologies = new LinkedHashMap<>();

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--port" -> port = Integer.parseInt(args[++i]);
                case "--shard" -> {
                    String arg = args[++i];
                    int eq = arg.indexOf('=');
                    if (eq <= 0) {
                        System.err.println("Malformed --shard: " + arg);
                        return;
                    }
                    int shardId = Integer.parseInt(arg.substring(0, eq));
                    String[] hosts = arg.substring(eq + 1).split(",");
                    List<ShardEndpoint> endpoints = new ArrayList<>();
                    for (String hp : hosts) {
                        endpoints.add(ShardEndpoint.fromText(shardId + "=" + hp.trim()));
                    }
                    topologies.put(shardId, endpoints);
                }
                default -> {
                    System.err.println("Unknown option: " + args[i]);
                    return;
                }
            }
        }

        if (topologies.isEmpty()) {
            System.err.println("At least one --shard <id>=<masterHost>:<port>[,<slaveHost>:<port>...] is required");
            return;
        }

        RouterServer server = new RouterServer(topologies);
        server.start(port);
        System.out.println("[router] listening on port " + server.getPort());

        CountDownLatch shutdown = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.close();
            shutdown.countDown();
        }, "router-shutdown"));

        try {
            shutdown.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}