package ru.itmo.graphdb.replication;

import ru.itmo.graphdb.client.GraphDBClient;
import ru.itmo.graphdb.sharding.ShardEndpoint;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Представляет один ReplicaSet (Master + N Slaves) для конкретного шарда на стороне Router.
 */
public class ShardReplicaGroup implements AutoCloseable {

    private final int shardId;
    private final AtomicReference<NodeEndpoint> master;
    private final CopyOnWriteArrayList<NodeEndpoint> slaves;
    private final AtomicInteger rrCounter = new AtomicInteger(0);
    private final Consumer<String> pushEventSink;

    public record NodeEndpoint(String host, int port, GraphDBClient client) {
        public String address() {
            return host + ":" + port;
        }
    }

    public ShardReplicaGroup(int shardId,
                             ShardEndpoint masterEp,
                             List<ShardEndpoint> slaveEps,
                             Consumer<String> pushEventSink) {
        this.shardId = shardId;
        this.master = new AtomicReference<>(toNodeEndpoint(masterEp));
        this.slaves = new CopyOnWriteArrayList<>();
        for (ShardEndpoint s : slaveEps) {
            this.slaves.add(toNodeEndpoint(s));
        }
        this.pushEventSink = pushEventSink;
    }

    private static NodeEndpoint toNodeEndpoint(ShardEndpoint ep) {
        // Короткие таймауты для быстрого обнаружения падения ноды
        return new NodeEndpoint(ep.host(), ep.port(), new GraphDBClient(ep.host(), ep.port(), 500, 1500));
    }

    public int getShardId() {
        return shardId;
    }

    public String getMasterAddress() {
        return master.get().address();
    }

    /**
     * Выполняет запись на Master. При сетевом отказе Master автоматически промоутит Slave.
     */
    public synchronized String executeWrite(String command) {
        NodeEndpoint currentMaster = master.get();
        String resp = currentMaster.client().execute(command);
        if (!isNetworkFailure(resp)) {
            return resp;
        }

        // Master упал — пробуем failover на первый живой Slave
        if (promoteNextSlave()) {
            return master.get().client().execute(command);
        }
        if (pushEventSink != null) {
            pushEventSink.accept("SHARD_UNAVAILABLE shard=" + shardId);
        }
        return resp;
    }

    /**
     * Выполняет чтение со Slave (Round-Robin) с fallback на Master.
     */
    public String executeRead(String command) {
        List<NodeEndpoint> currentSlaves = new ArrayList<>(slaves);
        if (!currentSlaves.isEmpty()) {
            int startIdx = Math.abs(rrCounter.getAndIncrement() % currentSlaves.size());
            for (int i = 0; i < currentSlaves.size(); i++) {
                NodeEndpoint candidate = currentSlaves.get((startIdx + i) % currentSlaves.size());
                String resp = candidate.client().execute(command);
                if (!isNetworkFailure(resp)) {
                    return resp;
                }
            }
        }
        // Fallback на Master (если все слейвы умерли или их нет)
        NodeEndpoint currentMaster = master.get();
        String resp = currentMaster.client().execute(command);
        if (isNetworkFailure(resp) && promoteNextSlave()) {
            return master.get().client().execute(command);
        }
        return resp;
    }

    private boolean promoteNextSlave() {
        for (NodeEndpoint candidate : slaves) {
            String promoteResp = candidate.client().execute("_PROMOTE");
            if (promoteResp.startsWith("OK:")) {
                NodeEndpoint oldMaster = master.getAndSet(candidate);
                slaves.remove(candidate);
                oldMaster.client().close();
                if (pushEventSink != null) {
                    pushEventSink.accept("MASTER_CHANGED shard=" + shardId + " new_master=" + candidate.address());
                }
                return true;
            }
        }
        return false;
    }

    private static boolean isNetworkFailure(String resp) {
        return resp.startsWith("ERROR: connection refused")
                || resp.startsWith("ERROR: timeout")
                || resp.startsWith("ERROR: server closed connection")
                || resp.startsWith("ERROR: I/O error");
    }

    @Override
    public void close() {
        master.get().client().close();
        for (NodeEndpoint s : slaves) {
            s.client().close();
        }
    }
}
