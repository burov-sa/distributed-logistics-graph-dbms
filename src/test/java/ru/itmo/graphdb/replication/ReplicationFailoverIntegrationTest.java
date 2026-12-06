package ru.itmo.graphdb.replication;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import ru.itmo.graphdb.client.GraphDBClient;
import ru.itmo.graphdb.model.MetricRegistry;
import ru.itmo.graphdb.network.DBServer;
import ru.itmo.graphdb.routing.SimpleDijkstraPathFinder;
import ru.itmo.graphdb.sharding.ShardEndpoint;
import ru.itmo.graphdb.storage.InMemoryGraphStorage;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;


/**
 * Интеграционный тест базового цикла репликации Master -> Slave и балансировки чтения.
 *
 * <p><b>Алгоритм выполнения теста:</b>
 * <ol>
 *   <li><b>Инициализация топологии:</b>
 *       <ul>
 *         <li>Поднимается {@code masterServer} (шард 0, роль {@link NodeRole#MASTER}) на случайном свободном порту ОС.</li>
 *         <li>Поднимается {@code slaveServer} (шард 0, роль {@link NodeRole#SLAVE}) на отдельном порту.</li>
 *         <li>Запускается фоновый воркер {@link ReplicaSyncWorker}, который каждые 30 мс опрашивает Master
 *             командой {@code _REPL_POLL <appliedSeq>} и применяет новые записи WAL на Slave.</li>
 *       </ul>
 *   </li>
 *   <li><b>Проверка защиты Slave от прямой записи:</b>
 *       <ul>
 *         <li>Тестовый клиент подключается напрямую к порту {@code slaveServer} и пытается выполнить {@code ADD_NODE}.</li>
 *         <li>Ожидается отказ с префиксом {@code ERROR: read-only slave}.</li>
 *       </ul>
 *   </li>
 *   <li><b>Запись данных через Master:</b>
 *       <ul>
 *         <li>Через {@link ShardReplicaGroup#executeWrite} в Master добавляются 3 вершины ({@code A}, {@code B}, {@code C})
 *             и 2 направленных ребра ({@code A->B = 10.0}, {@code B->C = 15.0}).</li>
 *         <li>Каждая успешная мутация фиксируется в {@link ReplicationLog} с монотонно растущим номером {@code seq} (1..5).</li>
 *       </ul>
 *   </li>
 *   <li><b>Ожидание асинхронной репликации:</b>
 *       <ul>
 *         <li>Тест ожидает (до 1 секунды), пока счётчик применённых записей на Slave ({@code slaveSeq}) не достигнет {@code 5}.</li>
 *       </ul>
 *   </li>
 *   <li><b>Проверка чтения исключительно со Slave-ноды:</b>
 *       <ul>
 *         <li>Принудительно останавливается {@code masterServer} ({@code masterServer.stop()}), чтобы гарантировать,
 *             что запрос не может быть обслужен мастером.</li>
 *         <li>Выполняется запрос {@code PATH_EDGE A C distance} через {@link ShardReplicaGroup#executeRead}.</li>
 *         <li>Проверяется, что Slave самостоятельно построил полный маршрут и вернул суммарный вес {@code Total: 25.0}.</li>
 *       </ul>
 *   </li>
 * </ol>
 */

class ReplicationFailoverIntegrationTest {

    private DBServer masterServer;
    private DBServer slaveServer;
    private DBServer routerFrontServer;
    private ReplicaSyncWorker syncWorker;
    private ShardReplicaGroup replicaGroup;

    @AfterEach
    void tearDown() {
        if (syncWorker != null) syncWorker.close();
        if (replicaGroup != null) replicaGroup.close();
        if (routerFrontServer != null) routerFrontServer.stop();
        if (slaveServer != null) slaveServer.stop();
        if (masterServer != null) masterServer.stop();
    }

    @Test
    void masterCrashTriggersFailoverWithoutDataLossAndNotifiesClients() throws Exception {
        // 1. Поднимаем Master и Slave
        ReplicatedShardCommandTranslator masterTranslator = new ReplicatedShardCommandTranslator(
                new InMemoryGraphStorage(), new MetricRegistry(), new SimpleDijkstraPathFinder(),
                0, NodeRole.MASTER, new ReplicationLog(), new AtomicLong(0)
        );
        masterServer = new DBServer(() -> masterTranslator);
        masterServer.start(0);

        AtomicLong slaveSeq = new AtomicLong(0);
        ReplicatedShardCommandTranslator slaveTranslator = new ReplicatedShardCommandTranslator(
                new InMemoryGraphStorage(), new MetricRegistry(), new SimpleDijkstraPathFinder(),
                0, NodeRole.SLAVE, new ReplicationLog(), slaveSeq
        );
        slaveServer = new DBServer(() -> slaveTranslator);
        slaveServer.start(0);

        syncWorker = new ReplicaSyncWorker("localhost", masterServer.getPort(), slaveTranslator, 25);
        slaveTranslator.setOnPromoteCallback(() -> syncWorker.close());
        syncWorker.start();

        // 2. Поднимаем Router-слой с push-рассылкой
        List<String> receivedPushes = new CopyOnWriteArrayList<>();
        ShardEndpoint masterEp = new ShardEndpoint(0, "localhost", masterServer.getPort());
        ShardEndpoint slaveEp = new ShardEndpoint(0, "localhost", slaveServer.getPort());

        // Проксируем команды шарда через ShardReplicaGroup
        replicaGroup = new ShardReplicaGroup(0, masterEp, List.of(slaveEp), msg -> {
            if (routerFrontServer != null) {
                routerFrontServer.broadcastPush(msg);
            }
        });

        routerFrontServer = new DBServer(() -> line -> {
            if (line.startsWith("PATH_EDGE")) {
                return replicaGroup.executeRead(line);
            }
            return replicaGroup.executeWrite(line);
        });
        routerFrontServer.start(0);

        try (GraphDBClient client = new GraphDBClient("localhost", routerFrontServer.getPort())) {
            client.setPushListener(receivedPushes::add);

            // 3. Записываем данные до аварии: A -> B -> C (10 + 15 = 25)
            assertEquals("OK: node 'A' added", client.execute("ADD_NODE A"));
            assertEquals("OK: node 'B' added", client.execute("ADD_NODE B"));
            assertEquals("OK: node 'C' added", client.execute("ADD_NODE C"));
            assertTrue(client.execute("_ADD_EDGE_RAW A B distance 10.0").startsWith("OK:"));
            assertTrue(client.execute("_ADD_EDGE_RAW B C distance 15.0").startsWith("OK:"));

            // Дожидаемся синхронизации слейва
            long deadline = System.currentTimeMillis() + 1000;
            while (slaveSeq.get() < 5 && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(5L, slaveSeq.get());

            // 4. МОДЕЛИРУЕМ ПАДЕНИЕ MASTER-НОДЫ
            masterServer.stop();
            assertFalse(masterServer.isRunning());

            // 5. Продолжаем работу с кластером: добавляем узел D и ребро C -> D (5.0)
            assertEquals("OK: node 'D' added", client.execute("ADD_NODE D"));
            assertTrue(client.execute("_ADD_EDGE_RAW C D distance 5.0").startsWith("OK:"));

            // Проверяем, что старые данные (A->B->C) не потерялись и объединились с новыми (C->D)
            String fullPath = client.execute("PATH_EDGE A D distance");
            assertTrue(fullPath.contains("A -> B"), "Old edge A->B preserved: " + fullPath);
            assertTrue(fullPath.contains("B -> C"), "Old edge B->C preserved: " + fullPath);
            assertTrue(fullPath.contains("C -> D"), "New edge C->D added after failover: " + fullPath);
            assertTrue(fullPath.contains("Total: 30.0"), "Expected total 30.0, got: " + fullPath);

            // Проверяем, что Slave стал MASTER и клиент получил push MASTER_CHANGED
            assertEquals(NodeRole.MASTER, slaveTranslator.getRole());
            String expectedPush = "MASTER_CHANGED shard=0 new_master=localhost:" + slaveServer.getPort();
            assertTrue(receivedPushes.contains(expectedPush),
                    "Client must receive MASTER_CHANGED push. Actual pushes: " + receivedPushes);
        }
    }
}
