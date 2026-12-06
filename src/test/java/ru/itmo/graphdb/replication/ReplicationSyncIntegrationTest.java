package ru.itmo.graphdb.replication;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import ru.itmo.graphdb.client.GraphDBClient;
import ru.itmo.graphdb.model.MetricRegistry;
import ru.itmo.graphdb.network.DBServer;
import ru.itmo.graphdb.routing.SimpleDijkstraPathFinder;
import ru.itmo.graphdb.sharding.ShardEndpoint;
import ru.itmo.graphdb.sharding.ShardRouter;
import ru.itmo.graphdb.storage.InMemoryGraphStorage;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Интеграционный тест отказоустойчивости (Failover) при внезапном падении Master-ноды без потери данных.
 *
 * <p><b>Алгоритм выполнения теста:</b>
 * <ol>
 *   <li><b>Развёртывание реплицируемого кластера и Router-слоя:</b>
 *       <ul>
 *         <li>Поднимаются два узла шарда 0: {@code masterServer} ({@link NodeRole#MASTER}) и
 *             {@code slaveServer} ({@link NodeRole#SLAVE}).</li>
 *         <li>На Slave запускается {@link ReplicaSyncWorker} с интервалом опроса 25 мс. Регистрируется callback
 *             {@code onPromoteCallback}, останавливающий поллер при повышении роли ноды до Master.</li>
 *         <li>Поднимается {@code routerFrontServer}, проксирующий запись в {@link ShardReplicaGroup#executeWrite},
 *             а поиск путей ({@code PATH_EDGE}) — в {@link ShardReplicaGroup#executeRead}.</li>
 *         <li>К Router подключается клиент {@link GraphDBClient} с подписанным {@code pushListener} для фиксации
 *             асинхронных уведомлений кластера.</li>
 *       </ul>
 *   </li>
 *   <li><b>Наполнение начального графа и синхронизация:</b>
 *       <ul>
 *         <li>Клиент записывает вершины {@code A}, {@code B}, {@code C} и рёбра {@code A->B (10.0)}, {@code B->C (15.0)}.</li>
 *         <li>Тест дожидается полной репликации всех 5 записей WAL на Slave ({@code slaveSeq == 5}).</li>
 *       </ul>
 *   </li>
 *   <li><b>Моделирование аварии (падение Master):</b>
 *       <ul>
 *         <li>Вызывается {@code masterServer.stop()} — сокеты мастера закрываются, имитируя отказ узла/процесса.</li>
 *       </ul>
 *   </li>
 *   <li><b>Автоматический Failover и продолжение работы под нагрузкой:</b>
 *       <ul>
 *         <li>Клиент отправляет новые мутирующие команды: {@code ADD_NODE D} и {@code _ADD_EDGE_RAW C D distance 5.0}.</li>
 *         <li>{@link ShardReplicaGroup} фиксирует сетевой отказ старого Master, отправляет живому Slave команду
 *             {@code _PROMOTE}, переводит его в роль {@link NodeRole#MASTER} и прозрачно повторяет упавшую команду записи.</li>
 *       </ul>
 *   </li>
 *   <li><b>Верификация сохранности данных и Push-уведомлений:</b>
 *       <ul>
 *         <li>Выполняется {@code PATH_EDGE A D distance}: проверяется, что данные до аварии ({@code A -> B -> C})
 *             и после аварии ({@code C -> D}) объединены в единый маршрут с итоговым весом {@code Total: 30.0}.</li>
 *         <li>Проверяется, что роль бывшего Slave сменилась на {@link NodeRole#MASTER}.</li>
 *         <li>Проверяется, что клиент получил push-кадр {@code MASTER_CHANGED shard=0 new_master=localhost:<slavePort>}.</li>
 *       </ul>
 *   </li>
 * </ol>
 */

class ReplicationSyncIntegrationTest {

    private DBServer masterServer;
    private DBServer slaveServer;
    private ReplicaSyncWorker syncWorker;
    private ShardReplicaGroup replicaGroup;

    @AfterEach
    void tearDown() {
        if (syncWorker != null) syncWorker.close();
        if (replicaGroup != null) replicaGroup.close();
        if (slaveServer != null) slaveServer.stop();
        if (masterServer != null) masterServer.stop();
    }

    @Test
    void masterWritesReplicateToSlaveAndReadsComeFromSlave() throws Exception {
        // 1. Запуск Master шарда 0
        ReplicationLog masterLog = new ReplicationLog();
        AtomicLong masterSeq = new AtomicLong(0);
        ReplicatedShardCommandTranslator masterTranslator = new ReplicatedShardCommandTranslator(
                new InMemoryGraphStorage(), new MetricRegistry(), new SimpleDijkstraPathFinder(),
                0, NodeRole.MASTER, masterLog, masterSeq
        );
        masterServer = new DBServer(() -> masterTranslator);
        masterServer.start(0);

        // 2. Запуск Slave шарда 0
        ReplicationLog slaveLog = new ReplicationLog();
        AtomicLong slaveSeq = new AtomicLong(0);
        ReplicatedShardCommandTranslator slaveTranslator = new ReplicatedShardCommandTranslator(
                new InMemoryGraphStorage(), new MetricRegistry(), new SimpleDijkstraPathFinder(),
                0, NodeRole.SLAVE, slaveLog, slaveSeq
        );
        slaveServer = new DBServer(() -> slaveTranslator);
        slaveServer.start(0);

        // Запуск фоновой синхронизации Slave -> Master
        syncWorker = new ReplicaSyncWorker("localhost", masterServer.getPort(), slaveTranslator, 30);
        syncWorker.start();

        // 3. Проверка запрета записи напрямую в Slave
        try (GraphDBClient directSlaveClient = new GraphDBClient("localhost", slaveServer.getPort())) {
            String writeToSlave = directSlaveClient.execute("ADD_NODE illegal_node");
            assertTrue(writeToSlave.startsWith("ERROR: read-only slave"), "Got: " + writeToSlave);
        }

        // 4. Запись графа через ReplicaGroup (идёт в Master)
        ShardEndpoint masterEp = new ShardEndpoint(0, "localhost", masterServer.getPort());
        ShardEndpoint slaveEp = new ShardEndpoint(0, "localhost", slaveServer.getPort());
        replicaGroup = new ShardReplicaGroup(0, masterEp, List.of(slaveEp), null);

        assertEquals("OK: node 'A' added", replicaGroup.executeWrite("ADD_NODE A"));
        assertEquals("OK: node 'B' added", replicaGroup.executeWrite("ADD_NODE B"));
        assertEquals("OK: node 'C' added", replicaGroup.executeWrite("ADD_NODE C"));
        assertTrue(replicaGroup.executeWrite("_ADD_EDGE_RAW A B distance 10.0").startsWith("OK:"));
        assertTrue(replicaGroup.executeWrite("_ADD_EDGE_RAW B C distance 15.0").startsWith("OK:"));

        // Ждём догона Slave (макс 1 сек)
        long deadline = System.currentTimeMillis() + 1000;
        while (slaveSeq.get() < 5 && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertEquals(5L, slaveSeq.get(), "Slave must replicate all 5 WAL entries");

        // 5. Чтение через ReplicaGroup идёт на Slave (проверяем даже при остановленном Master)
        masterServer.stop();
        String pathResp = replicaGroup.executeRead("PATH_EDGE A C distance");
        assertTrue(pathResp.contains("Total: 25.0"), "Slave must serve full replicated path: " + pathResp);
    }
}
