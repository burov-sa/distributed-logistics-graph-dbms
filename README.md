# Distributed Graph DBMS for AnyLogic Logistics Simulation

Проект по разработке легковесной распределенной графовой СУБД на Java по дисциплине **Параллельная и распределенная обработка данных** в университете ИТМО. В ходе разработки система оптимизируется для решения задач мультикритериальной маршрутизации агентов в среде имитационного моделирования **AnyLogic**.

**Группа:** ПИРСБД

**Студент:** Буров С.А. (563821)

---

## 1. Архитектурный кейс

Для решения аналитических, оптимизационных и прогностических задач разрабатываются имитационные модели транспортной логистики в среде AnyLogic. Имитационная модель представляет собой Java приложения, фундаментом которой являются библиотеки среды AnyLogic. При моделировании крупных транспортных логистических сетей для нахождения расстояний используются встроенные ГИС-карты и тяжелые вычисления путей для тысяч агентов перегружают CPU при моделировании. Предлагается разработать СУБД оптимизированную под решения задач транспортной логистики, которая сможет вынести эти вычисления в распределенный кластер.

### Предлагаемая структура данных графа
* **Узлы (Nodes):** Логистические объекты.
  * Свойства: **id**, **label**, **attributes** (метаданные, например, вместимость или количество ворот приёмки/отгрузки).
* **Связи (Edges):** Транспортные маршруты (**ROUTE_TO**).
  * Свойства (метрики веса): Задаваемые пользователем, уже имеемые по умолчанию: **time** (часы), **distance** (километры), **cost** (рубли/условные единицы).

---

## 2. План реализации учебного проекта

* [x] **Этап 1: Обобщённая архитектура, концепция, основные классы и интерфейсы**
* [x] **Этап 2: Ядро СУБД** - Разработка методов сохранения и получения данных на одной ноде.
* [x] **Этап 3: Сетевой слой и Клиент** — Разработка сервера БД на основе TCP socket + length-prefixed text и легковесного Java-клиента (.jar) для импорта в AnyLogic.
* [x] **Этап 4: Шардирование графа** — Горизонтальное масштабирование при нехватке памяти. Распределение узлов по хэшу ID между независимыми нодами СУБД.
* [x] **Этап 5: Репликация Master-Slave** — Реализация отказоустойчивости. Запись идет на Master ноду, чтение тяжелых маршрутов агентами AnyLogic балансируется по Slave-нодам.



---

## 3. Архитектура ядра (классы и интерфейсы)

На диаграмме приведены слои модели разрабатываемой графовой базы данных и их взаимосвязь.

![клиентский слой --> сетевой слой --> слой маршрутизации --> слой хранения --> модельный слой](schema-Stack%20Diagram.drawio.png)


Архитектура строится на принципах слабой связанности (**Low Coupling**). К примеру, модуль хранения (**GraphStorage**) абстрагирован от алгоритмов поиска путей (**PathFinder**). На представленной ниже диаграмме классов, классы у которых не обозначены параметры и/или методы на текущем этапе являются заглушками, которые будут дорабатываться на последующих этапах. В том числе будут добавляться дополнительные интерфейсы и их имплементация для реализации механизмов репликации и шардирования. Оригиналы схем в файле **schema.drawio (редактор draw.io)** в корневом каталоге проекта.

![диаграмма классов](schema-Class%20Diagram.drawio.png)

---

## 4. Файловая структура проекта

```text
distributed-logistics-graph-dbms/
├── .gitignore
├── pom.xml 
├── readme.md
└── src/
    ├── main/
    │   └── java/
    │       └── ru/itmo/graphdb/
    │           ├── client/ 
    │           │   ├── CommandExecutor.java                # Контракт исполнителя команд (абстракция для сети и шардирования)
    │           │   ├── CommandTranslator.java              # Транслятор команд СУБД 
    │           │   └── GraphDBClient.java                  # API-клиент для агентов AnyLogic
    │           ├── model/     
    │           │   ├── CustomMetric.java                   # Дополнительные пользовательские метрики рёбер
    │           │   ├── DefaultMetric.java                  # Метрики рёбер по умолчанию для транспортной логистики (DISTANCE, TIME, COST)
    │           │   ├── Edge.java                           # Сущность ребра (маршрута)
    │           │   ├── Metric.java                         # Метрика рёбер
    │           │   ├── MetricRegistry.java                 # Регистр используемых метрик рёбер
    │           │   └── Node.java                           # Сущность вершины (логистический объект)
    │           ├── network/      
    │           │   ├── protocol/  
    │           │   │   ├── FrameType.java                  # Тип кадра протокола (REQ, RESP, PUSH)
    │           │   │   ├── Frame.java                      # Один кадр протокола: тип + payload
    │           │   │   └── Frames.java                     # Утилита сериализации/десериализации кадров
    │           │   ├── CommandExecutorFactory.java         # Фабрика исполнителей команд на соединение
    │           │   ├── ClientHandler.java                  # Обработчик одного сетевого соединения
    │           │   └── DBServer.java                       # Точка входа и запуска сервера БД (standalone / shard / master / slave)         
    │           ├── replication/
    │           │   ├── NodeRole.java                       # Роли ноды в группе репликации (MASTER, SLAVE)
    │           │   ├── ReplicationEntry.java               # Запись WAL-журнала (seq + команда) и сериализация
    │           │   ├── ReplicationLog.java                 # Потокобезопасный журнал мутаций шарда (WAL)
    │           │   ├── ReplicatedShardCommandTranslator.java # Исполнитель команд реплицируемого шарда (_REPL_POLL, _PROMOTE)
    │           │   ├── ReplicaSyncWorker.java              # Фоновый поток синхронизации Slave -> Master
    │           │   ├── ShardReplicaGroup.java              # Управление группой Master + Slaves одного шарда и failover
    │           │   ├── ReplicatedShardedGraphStorage.java  # Реализация GraphStorage поверх реплицируемых шардов (чтение со Slaves)
    │           │   └── ReplicatedRouterCommandTranslator.java # Маршрутизатор команд на Router для реплицированного кластера
    │           ├── router/  
    │           │   ├── ShardedGraphStorage.java            # Реализация GraphStorage поверх шардов (маршрутизация getNode/getEdgesFrom)
    │           │   ├── RouterCommandTranslator.java        # Транслятор команд на Router (маршрутизация и fan-out)
    │           │   └── RouterServer.java                   # Точка входа Router-ноды (композиция DBServer + ShardRouter + push SHARD_MAP)
    │           ├── routing/  
    │           │   ├── PathFinder.java                     # Интерфейс поиска путей в графе 
    │           │   └── SimpleDijkstraPathFinder.java       # Реализация поиска путей в графе Дейкстрой
    │           ├── sharding/
    │           │   ├── ShardCommandTranslator.java         # Транслятор команд на шард-ноде (внутренние _-команды)
    │           │   ├── ShardEndpoint.java                  # Описание шарда (shardId, host, port)
    │           │   └── ShardRouter.java                    # Раскладка узлов по шардам (consistent hashing) и топология
    │           └── storage/  
    │               ├── GraphStorage.java                   # Базовый интерфейс хранилища
    │               └── InMemoryGraphStorage.java           # Локальная реализация  
    └── test/
        └── java/
            └── ru/itmo/graphdb/
                ├── client/ 
                │   ├── CommandTranslatorTest.java          # Unit-тесты транслятора команд СУБД 
                │   ├── ConsoleRepl.java                    # Тестовый REPL для ввода команд
                │   ├── DemoClientTest.java                 # Тестовая БД
                │   └── GraphDBClientTest.java              # Тесты TCP-клиента (включая протокол и push)
                ├── network/
                │   └── DBServerTest.java                   # Тесты сетевого слоя и жизненного цикла сервера
                ├── replication/
                │   ├── ReplicationSyncIntegrationTest.java     # Интеграционные тесты репликации Master -> Slave и чтения со Slave
                │   └── ReplicationFailoverIntegrationTest.java # Интеграционные тесты падения Master, failover и push MASTER_CHANGED
                ├── router/
                │   ├── PushProtocolIntegrationTest.java    # Интеграционные тесты push-уведомлений (SHARD_MAP)
                │   ├── ShardedClusterIntegrationTest.java  # Интеграционные тесты маршрутизации команд через Router
                │   ├── ShardedClusterRobustnessIntegrationTest.java # Тесты отказоустойчивости кластера и конкурентной нагрузки
                │   └── ShardedGridPathfindingIntegrationTest.java   # Интеграционные тесты PATH_EDGE (в т.ч. через границы шардов)
                ├── routing/     
                │   └── SimpleDijkstraPathFinderTest.java   # Unit-тесты нахождения кратчайшего пути алгоритмом Дейкстры
                └── sharding/
                    ├── ShardCommandTranslatorTest.java     # Unit-тесты внутренних _-команд шард-ноды
                    ├── ShardedClusterLifecycleIntegrationTest.java # Тесты SAVE_DB/READ_DB на шардированном кластере
                    └── ShardRouterTest.java                # Unit-тесты раскладки узлов по шардам     
```

                    
---
## 4. Алфавит и структура команд для работы с СУБД

| Команда                                                                                                 | Операция                        |
| ------------------------------------------------------------------------------------------------------- |---------------------------------|
| CREATE_DB &lt;name_db&gt;                                                                               | Создание базы данных            |
| READ_DB &lt;name_db&gt;                                                                                 | Чтение базы данных с диска      |
| SAVE_DB &lt;name_db&gt;                                                                                 | Сохранение базы данных на диск  |
| ADD_METRIC &lt;metric&gt;                                                                               | Добавление новой метрики        |
| DELETE_METRIC &lt;metric&gt;                                                                            | Удаление метрики                |
| PRINT_METRICS                                                                                           | Вывод имеющихся                 |
| ADD_NODE &lt;name_node&gt;                                                                              | Добавление вершины              |
| SET_PARAMETER &lt;name_node&gt; &lt;name_parameter&gt; &lt;value_parameter&gt;                          | Задание параметра вершины       |
| DELETE_NODE &lt;name_node&gt;                                                                           | Удаление вершины                |
| ADD_EDGE &lt;name_node_source&gt; &lt;name_node_destination&gt; &lt;metric&gt; &lt;metric_value&gt;     | Добавление связи                |
| PRINT_EDGES &lt;name_node&gt;                                                                           | Вывод связей вершины            |
| PRINT_EDGES &lt;name_node&gt; &lt;name_node&gt;                                                         | Вывод связей пары вершин        |
| DELETE_EDGE <id_edge>                                                                                   | Удаление связи                  |
| PATH_EDGE &lt;name_node_source&gt; &lt;name_node_destination&gt; &lt;metric&gt;                         | Кратчайший путь между вершинами |

>[!NOTE]
>В тестовых классах для тестирования ввода команд разработан REPL. Он реализован в основном методе класса `test.ConsoleRepl`
> 
---
## 5. Архитектура ноды СУБД
| Компонент | Создаётся | Разделяется между клиентами | Функция                                                                                                                                                                                                                              |
|---|---|---|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `DBServer` | 1 раз | — | Управление жизненным циклом сервера (start(port)/stop(), открытие и закрытие ServerSocket, запуск и  остановка accept-потока), процессы accept-loop, создаёт пул на 8 потоков с внутренней неограниченной очередью для обработки подключений |
| `GraphStorage` | 1 раз | **да** | Создаёт и хранит граф СУБД - один на ноду                                                                                                                                                                                            |
| `MetricRegistry` | 1 раз | **да** | Использует глобальный для СУБД метрики                                                                                                                                                                                               |
| `PathFinder` | 1 раз | **да** | Stateless, безопасен                                                                                                                                                                                                                 |
| `ServerSocket` | 1 раз | — | Один порт                                                                                                                                                                                                                            |
| `ExecutorService` | 1 раз | — | Ограничивает число потоков обработчиков заданным параметром (сейчас 8) для безопасности                                                                                                                                              |
| `activeClients` | 1 раз | — | Потокобезопасно хранит клиентов Set<Socket>, позволяет безопасно их закрывать (для принудительного `close()` в `stop()`)                                                                                                             |
| `acceptThread` | 1 раз | — | Выделенный acceptor, крутит accept() и передаёт содинение в пул.                                                                                                                                                                     |
| `ClientHandler` | на соединение | **нет** | Свой `readUTF`/`writeUTF` цикл (прочитать команду -> выполнить -> записать ответ). Живёт ровно столько, сколько TCP-соединение                                                                                                       |
| `CommandTranslator` | на соединение | **нет** | Изоляция `currentDbName`, часть сессии клиента. Создаётся в acceptLoop  перед submit, умирает вместе с ClientHandler.                                                                                                                |
| `Socket` / `DataIn` / `DataOut` | на соединение | **нет** | Один канал = один диалог                                                                                                                                                                                                             |

### 5.1 Структура ноды
![структура ноды](schema-Structure%20Node.drawio.png)
### 5.2 Состояний сервера (`DBServer`)
![состояния сервера](schema-DB%20Server%20State.drawio.png)
### 5.3 Детализация обработчика подключения клиента (`ClientHandler`)
![поток клиента](schema-Flow%20ClientHandle.drawio.png)
### 5.4 Детализация обработчика подключения клиента (`ClientHandler`)
![диаграмма взаимодействия с нодой](schema-%20Sequence%20Diagram%20ClientNode.drawio.png)

## 6. Шардирование графа

> Раздел описывает Этап 4. Архитектурная цель - горизонтальное масштабирование
> при нехватке памяти на одной ноде. Ключевое ограничение: **клиент ничего не
> знает о шардах**, используется разработанный ранее `SimpleDijkstraPathFinder`,
> который не изменился при шардировании.

### 6.1 Алгоритм выбора шарда (Consistent Hashing)

Маршрутизация данных между шардами выполняется на стороне **Router** в классе `ShardRouter` с использованием **согласованного хеширования (Consistent Hashing)** поверх 64-битной хеш-функции **FNV-1a** (с финализатором MurmurHash3).

#### a. Построение хеш-кольца
* При инициализации `ShardRouter` каждый физический шард отображается на кольцо в виде **100 виртуальных узлов (vnodes)** (`DEFAULT_VIRTUAL_NODES_PER_SHARD = 100`).
* Позиция каждого виртуального узла в 64-битном пространстве `[-2^63, 2^63 - 1]` вычисляется как `fnv1a64("vnode:<shardId>:<v>")` и сохраняется в отсортированном дереве `TreeMap<Long, ShardEndpoint>`.

#### b. Определение целевого шарда для вершины и ребра
* **Для вершины (`nodeId`):**
  1. Вычисляется хеш идентификатора: `h = fnv1a64(nodeId)`.
  2. На кольце выбирается первый виртуальный узел по часовой стрелке (`ring.ceilingEntry(h)`). Если `h` превышает максимальный ключ на кольце, поиск замыкается на первый узел (`ring.firstEntry()`).
  3. Возвращается `shardId` физического шарда, которому принадлежит найденный виртуальный узел.
* **Для направленного ребра (`A -> B`):**
  * Отдельное хеширование для рёбер не применяется: ребро всегда размещается **на домашнем шарде исходной вершины `A`** (`shardForNode(sourceId)`).
  * Такой подход (локальный список смежности) гарантирует, что при работе алгоритма Дейкстры (`SimpleDijkstraPathFinder`) получение всех исходящих маршрутов из вершины выполняется за **один сетевой запрос** без опроса всего кластера.

#### c. Обоснование выбора алгоритма
* **Равномерность балансировки:** использование 100 виртуальных узлов на шард исключает перекосы нагрузки и распределяет вершины между шардами с точностью до долей процента.
* **Лавинный эффект и детерминизм:** 64-битный FNV-1a с финализатором MurmurHash3, в отличие от стандартного `String.hashCode()`, детерминирован между запусками JVM и равномерно разносит похожие строковые ключи (`node1`, `node2`, `node3`) по разным участкам кольца.
* **Минимальное перемещение данных (Minimal Movement):** при добавлении или удалении физического шарда перераспределяется только ~`1/(N + 1)` ключей, а не весь граф целиком.

### 6.2. Топология
![schema-Топология шардирования.drawio.png](schema-%D0%A2%D0%BE%D0%BF%D0%BE%D0%BB%D0%BE%D0%B3%D0%B8%D1%8F%20%D1%88%D0%B0%D1%80%D0%B4%D0%B8%D1%80%D0%BE%D0%B2%D0%B0%D0%BD%D0%B8%D1%8F.drawio.png)

* **Клиент** подключается только к Router. `new GraphDBClient(routerHost, routerPort)`
  — тот же API, что и на Этапе 3.
* **Router** держит по одному `GraphDBClient` на каждый шард. Маршрутизация
  клиентских команд — `RouterCommandTranslator`.
* **Шард** — это `DBServer` с фабрикой на `ShardCommandTranslator`. Сервер
  ничего не знает про шардирование: он просто использует тот `CommandExecutor`,
  который ему передали при запуске.

### 6.3. Модель данных

Правила раскладки (реализованы в `ShardRouter`):

* **Узел `X` живёт на шарде `h(X)`** — результат consistent hashing
  (FNV-1a 64-bit + кольцо из `ShardRouter.DEFAULT_VIRTUAL_NODES_PER_SHARD`
  виртуальных узлов на каждый шард). При добавлении/удалении шарда
  переезжает только ~`1/(N+1)` ключей.
* **Ребро `A → B` живёт на шарде своего source `h(A)`** — рядом с вершиной,
  из которой оно исходит (adjacency list).

Следствия:

* `getEdgesFrom(node)` — **всегда один сетевой вызов** на шард `h(node.id)`,
  без fan-out. Это ключ к тому, что `SimpleDijkstraPathFinder` продолжает
  работать через `GraphStorage`-абстракцию без изменений.
* `ADD_EDGE src dst` всегда маршрутизируется на `h(src)`; `dst` может лежать
  где угодно.
* **Заглушки (foreign stubs).** Если `dst` лежит на другом шарде, source-шард
  создаёт «лёгкий» `Node(dst)` с атрибутом `__foreign__=true` — только чтобы
  удовлетворить инвариант `InMemoryGraphStorage.addEdge`. При маршрутизации
  через Router `getNode(dst)` всё равно уйдёт на домашний шард `dst`, так
  что эта заглушка клиенту не видна.
* **Удаление узла — fan-out.** `DELETE_NODE X` рассылает `_DELETE_EDGES_TO X`
  на все шарды: на домашнем `InMemoryGraphStorage.deleteNode` снимет сам узел
  и его исходящие рёбра; на остальных — заглушки и случайно залетевшие
  входящие рёбра.

Ограничения:
* `hashCode % N` — при добавлении/удалении шарда все ключи переезжают.
* Топология фиксирована на старте Router. Broadcast нового `SHARD_MAP` уже
  подключённым клиентам (`DBServer.broadcastPush`) — инфраструктура готова для этапа 5.

### 6.4. Протокол (двунаправленный сокет)

Изначально протокол был «один UTF-туда — один UTF-обратно». Сокет
двунаправленный, и на Этапе 4 (репликация) серверу понадобится отправлять
клиенту асинхронные уведомления — события `MASTER_CHANGED`,
`SHARD_UNAVAILABLE` и т.п. Поэтому протокол расширен минимально — **типом
кадра**:

```text
[1 байт: FrameType.code] [2+N байт: writeUTF(payload)]

  REQ  = 1   клиент → сервер: команда
  RESP = 2   сервер → клиент: ответ на конкретный REQ
  PUSH = 3   сервер → клиент: асинхронное уведомление (в любой момент сеанса)
```

Классы: `network/protocol/FrameType.java`, `Frame.java`, `Frames.java`.

**Почему это безопасно при `synchronized execute()` на клиенте.** В полёте
всегда ровно один `REQ` на клиента (это гарантирует `GraphDBClient.execute`).
Значит, ответ — первый `RESP`-кадр после отправки, а всё, что прилетает до
него, — `PUSH`. Клиент в цикле `doExecute` разбирает кадры и передаёт
`PUSH` в листенер; листенер, установленный после первого `execute`, получает
все накопленные push'и в порядке поступления.

**Push-события Этапа 5.** При подключении клиента Router отправляет
`SHARD_MAP <id>=<host>:<port>;…` через `DBServer.setOnClientConnected` →
`ClientHandler.sendPush(...)`. Это использует тот же механизм, что и будущие
события репликации — для Этапа 4 остаётся только вызвать `broadcastPush`
с нужным текстом.

Дополнительно на обеих сторонах сокета включён `setTcpNoDelay(true)` и
потоки обёрнуты в `BufferedInputStream`/`BufferedOutputStream`:
* `Nagle + Delayed ACK` на request-response протоколе даёт ~40 мс на
  round-trip;
* `writeByte(type) + writeUTF(payload)` — 2–4 сисколла; буферизация
  сливает их в один TCP-сегмент.

При `PATH_EDGE` через границы шардов это критично: без `NODELAY` один
запрос с 10 round-trip'ами упирается в 10-секундный `readTimeout` клиента.

### 6.5. Внутренние команды шарда

`ShardCommandTranslator` расширяет `CommandTranslator`, добавляя команды
с префиксом `_`. Они не предназначены для пользователя и вызываются только
Router'ом:

| Команда | Назначение |
|---|---|
| `_GET_NODE <id>` | Вернуть `NODE\t<id>\t<attrs>` или `NOT_FOUND` |
| `_GET_EDGES_FROM <id>` | Список исходящих рёбер (по строке на ребро, формат save-файла); `NOT_FOUND` если узла нет, `NO_EDGES` если рёбер нет |
| `_DELETE_EDGES_TO <id>` | Удалить все входящие рёбра на `<id>` и локальную заглушку (для fan-out при `DELETE_NODE`) |
| `_ADD_EDGE_RAW <src> <dst> <m> <v>` | Добавить ребро без требования, чтобы `<dst>` был реальным узлом этого шарда; при отсутствии создаёт «заглушку» `dst` |
| `_CLEAR` | Очистить хранилище шарда (для `CREATE_DB`) |

Все прочие команды делегируются обычному `CommandTranslator` — шард остаётся
самодостаточной нодой.

### 6.6. Маршрутизация клиентских команд (Router)

`RouterCommandTranslator` реализует `CommandExecutor` и живёт на Router,
по экземпляру на клиентское соединение (изолирует `currentDbName`). Общие
компоненты — `ShardRouter`, `Map<Integer, GraphDBClient>`, `ShardedGraphStorage`,
`MetricRegistry`, `PathFinder` — шарятся.

Таблица маршрутизации:

| Команда клиента | Куда идёт |
|---|---|
| `ADD_NODE id` | `shard[h(id)] : ADD_NODE id` |
| `SET_PARAMETER id k v` | `shard[h(id)] : SET_PARAMETER …` |
| `DELETE_NODE id` | fan-out `_DELETE_EDGES_TO id` на все шарды |
| `ADD_EDGE src dst m v` | `shard[h(src)] : _ADD_EDGE_RAW …` |
| `PRINT_EDGES node` | `shard[h(node)] : PRINT_EDGES …` |
| `PRINT_EDGES src dst` | `shard[h(src)] : PRINT_EDGES …` |
| `DELETE_EDGE src->dst` | `shard[h(src)] : DELETE_EDGE …` |
| `PATH_EDGE src dst m` | **локально** через `ShardedGraphStorage` + `PathFinder` |
| `ADD_METRIC` / `DELETE_METRIC` | локальный `MetricRegistry` + fan-out всем шардам |
| `PRINT_METRICS` | локальный `MetricRegistry` (Router-авторитетен) |
| `CREATE_DB name` | fan-out `_CLEAR` всем шардам |
| `SAVE_DB name` | fan-out `SAVE_DB <name>.shard<id>` |
| `READ_DB name` | fan-out `READ_DB <name>.shard<id>` |

`SAVE_DB`/`READ_DB` используют суффикс `.<name>.shard<id>`: один логический
дамп БД раскладывается по файлам, по файлу на шард. `CREATE_DB` очищает все
шарды и фиксирует имя в сессии.

### 6.7. `PATH_EDGE` через границы шардов

`SimpleDijkstraPathFinder` принимает `GraphStorage` и обращается только к
`getNode(id)` и `getEdgesFrom(node)`. На Router вместо `InMemoryGraphStorage`
подставляется `ShardedGraphStorage implements GraphStorage`:

* `getNode(id)` — `_GET_NODE` на `shard[h(id)]`, парсинг `NODE\t<id>\t<attrs>`;
* `getEdgesFrom(node)` — `_GET_EDGES_FROM` на `shard[h(node.id)]`, парсинг
  многострочного ответа `EDGE\t<id>\t<src>\t<dst>\t<weights>`;
* `getEdgesBetween(src, dst)` — `getEdgesFrom(src)` + фильтр по `dst`;
* мутирующие методы — `UnsupportedOperationException` (запись только через
  `RouterCommandTranslator`).

Заглушки destination (`Node(dstId)` без атрибутов) для Dijkstra достаточны:
алгоритм использует только `getId()`. Это убирает лишний round-trip на
каждое ребро.

**Результат:** `PathFinder` и `SimpleDijkstraPathFinder` не менялись
вообще. Это прямое следствие принципа Low Coupling из README: модуль
маршрутизации не зависит от того, один это узел или кластер.

Известный трейд-офф: `PATH_EDGE` на маршруте из K вершин делает ~2K сетевых
вызовов (`getNode` + `getEdgesFrom`). Для демо это ок; очевидная оптимизация —
`CachingGraphStorage implements GraphStorage` как декоратор на время одного
запроса. `PathFinder` снова не трогается.

### 6.8. Push-канал: `SHARD_MAP` и задел на Этап 4

На коннект Router пушит клиенту топологию:

```text
PUSH SHARD_MAP 0=localhost:7000;1=localhost:7001;2=localhost:7002
```

Клиент получает событие через `GraphDBClient.setPushListener(Consumer<String>)`.
Push'и, пришедшие до установки листенера, буферизуются и выдаются при подписке.

Для Этапа 4 тот же канал используется под события:
* `SHARD_UNAVAILABLE shard=X` — Router не смог достучаться до шарда;
* `MASTER_CHANGED shard=X new_master=host:port` — при промоушене Slave в
  Master после падения.

Никаких новых механизмов не потребуется — только вызов `DBServer.broadcastPush`
из места, где произошло событие.

### 6.9. Ограничения и trade-offs

| Ограничение | Причина | Путь улучшения |
|---|---|---|
| `hashCode % N` | ~~Простота~~ **заменено на consistent hashing** | — (сделано) |
| Топология фиксирована на старте | Не реализована политика rebalance при изменении ring | Broadcast нового `SHARD_MAP` подключённым клиентам; consistent hashing уже даёт минимальное движение |
| `ShardedGraphStorage` шарит `GraphDBClient` на шард | `execute()` — `synchronized` | Per-connection пул клиентов на шард |
| `PATH_EDGE` делает O(K) round-trip'ов | Нет кэша промежуточных `getEdgesFrom` | `CachingGraphStorage`-декоратор на время запроса |
| Клиент может подключиться к шарду напрямую | Шард не отделяет клиентский порт от router-порта | Отдельный порт для `_`-команд, firewall / auth |
| `ShardedGraphStorage.getAllNodes()` не реализован | Dijkstra не требует | Добавить `_LIST_NODES` в `ShardCommandTranslator` |
| `DELETE_NODE` — O(N_shards) | Нет глобального индекса «кто ссылается на X» | Reverse-index, кэш входящих рёбер на шарде |

### 6.10. Тестирование

**Unit-тесты.**
* `ShardRouterTest` — детерминированность `h(id)`, распределение по шардам,
  wire-формат `SHARD_MAP`, валидация `shardId`/`port`, round-trip через
  `asText`/`fromText`.
* `ShardCommandTranslatorTest` — все `_`-команды, включая:
  * создание foreign stub при `_ADD_EDGE_RAW` с чужим `dst`;
  * запрет `_ADD_EDGE_RAW` из foreign stub;
  * `_DELETE_EDGES_TO` снимает и рёбра, и заглушки;
  * делегирование обычных команд в `CommandTranslator`;
  * регистрозависимость `_`-команд.

**Интеграционные тесты.**
* `ShardedClusterIntegrationTest` — базовая маршрутизация: `ADD_NODE` идёт
  на домашний шард, `PATH_EDGE` через границу шардов, кросс-шардовый
  `DELETE_NODE`, fan-out метрик, `CREATE_DB` очищает все шарды.
* `ShardedGridPathfindingIntegrationTest` — «двумерный» тест: сетка 4×4 на
  3 шардах, все пары вершин сверяются с эталоном (локальный `InMemoryGraphStorage`
  + `SimpleDijkstraPathFinder`). Дополнительно:
  * неравномерные веса — тоже сверка с эталоном;
  * форсированный зигзаг s0→s1→s2→s0, каждое ребро пересекает границу
    шардов;
  * «одна пара — два маршрута»: оптимальный по distance ≠ оптимальный
    по time.
* `ShardedClusterRobustnessIntegrationTest` — отказоустойчивость:
  * `PATH_EDGE` через мёртвый шард → `ERROR:`, Router жив;
  * путь целиком на живом шарде работает, несмотря на смерть другого;
  * восстановление после перезапуска шарда;
  * конкурентная нагрузка 4 потока × 8 `PATH_EDGE` = 32 запроса, 0 ошибок,
    у каждого клиента ровно один `SHARD_MAP` (нет реконнектов).
* `PushProtocolIntegrationTest` — протокол:
  * listener до `execute` — `SHARD_MAP` доставлен, `RESP` не съеден;
  * listener после `execute` — буферизованный `SHARD_MAP` доставлен;
  * push не ломает поток 20 подряд `execute`;
  * два клиента получают одинаковый `SHARD_MAP`.
* `ShardedClusterLifecycleIntegrationTest` — `SAVE_DB` создаёт по файлу
  на шард, `CREATE_DB` очищает всё, `READ_DB` восстанавливает кросс-шардовый
  путь с обоими весами; `READ_DB` несуществующего → `ERROR:`.
* `ShardRouterTest` — детерминированность `h(id)`, распределение по шардам,
  wire-формат `SHARD_MAP`, валидация `shardId`/`port`, round-trip через
  `asText`/`fromText`. Плюс проверки consistent hashing:
  * `shardForNode` возвращает **shardId**, а не индекс в списке (важно
    для ненулевых shardId);
  * размер кольца = `shards × vnodes`;
  * при 4 шардах и 10 000 ключей каждый шард получает 15-35% (ожидаемо ~25%);
  * при 200 vnodes на шард — 20-30% (тугая балансировка);
  * при добавлении 4-го шарда переезжает ~25% ключей (15-35%);
  * при удалении 3-го шарда переезжает ~33% ключей (20-45%).
  
### 6.11. Запуск кластера

```bash
# Шард 0
java -cp target/classes ru.itmo.graphdb.network.DBServer --port 7000 --shard-id 0

# Шард 1
java -cp target/classes ru.itmo.graphdb.network.DBServer --port 7001 --shard-id 1

# Router
java -cp target/classes ru.itmo.graphdb.router.RouterServer --port 5555 \
    --shard 0=localhost:7000 --shard 1=localhost:7001
```

Без `--shard-id` `DBServer.main` запускает standalone-ноду (Этап 3) — старый
сценарий остаётся рабочим. Router CLI принимает повторяемый флаг `--shard`
формата `<shardId>=<host>:<port>`.

## 7. Репликация Master-Slave и отказоустойчивость (Этап 5)

> Репликация накладывается поверх шардирования как модель **per-shard ReplicaSet**: каждый шард состоит из одного узла `MASTER` и N узлов `SLAVE`. Клиентский API (`GraphDBClient`) и алгоритм поиска пути (`SimpleDijkstraPathFinder`) остаются без изменений.
![schema-Топология репликаций.drawio.png](schema-%D0%A2%D0%BE%D0%BF%D0%BE%D0%BB%D0%BE%D0%B3%D0%B8%D1%8F%20%D1%80%D0%B5%D0%BF%D0%BB%D0%B8%D0%BA%D0%B0%D1%86%D0%B8%D0%B9.drawio.png)

### 7.1. Архитектура и модель репликации

* **Роли нод (`NodeRole`)**:
  * **`MASTER`** — принимает все мутирующие команды (`ADD_NODE`, `SET_PARAMETER`, `DELETE_NODE`, `ADD_EDGE`, `DELETE_EDGE`, `_ADD_EDGE_RAW`, `_DELETE_EDGES_TO`, `_CLEAR` и др.). После успешного выполнения (`OK:...`) команда записывается в локальный WAL-журнал (`ReplicationLog`) с монотонно возрастающим порядковым номером `seq`.
  * **`SLAVE`** — работает в режиме *read-only* (отклоняет мутации с ответом `ERROR: read-only slave`). Фоновый поток `ReplicaSyncWorker` периодически (по умолчанию раз в `50 мс`) опрашивает `MASTER` и накатывает новые записи журнала локально.
* **Балансировка нагрузки на Router (`ShardReplicaGroup`)**:
  * Все операции **записи** маршрутизируются на `MASTER` целевого шарда.
  * Операции **чтения** (`PATH_EDGE`, `PRINT_EDGES`, `_GET_NODE`, `_GET_EDGES_FROM`) балансируются по живым `SLAVE`-нодам шарда по алгоритму **Round-Robin**. Если `SLAVE`-ноды отсутствуют или временно недоступны, Router выполняет fallback на `MASTER`.
* **Автоматический Failover и Push-уведомления**:
  * При сетевом отказе `MASTER` (таймаут или `connection refused`) `ShardReplicaGroup` выбирает первый доступный `SLAVE`, отправляет ему команду `_PROMOTE`, назначает его новым `MASTER` и повторяет упавшую команду без потери данных.
  * Всем подключённым клиентам по существующему push-каналу (`DBServer.broadcastPush`) рассылается событие:
    ```text
    PUSH MASTER_CHANGED shard=<id> new_master=<host>:<port>
    ```
  * Если в группе не осталось ни одной живой реплики, клиентам отправляется `PUSH SHARD_UNAVAILABLE shard=<id>`.

#### Диаграмма последовательностей восстановления при падении ноды

![schema-Падение и восстановление ноды.drawio.png](schema-%D0%9F%D0%B0%D0%B4%D0%B5%D0%BD%D0%B8%D0%B5%20%D0%B8%20%D0%B2%D0%BE%D1%81%D1%81%D1%82%D0%B0%D0%BD%D0%BE%D0%B2%D0%BB%D0%B5%D0%BD%D0%B8%D0%B5%20%D0%BD%D0%BE%D0%B4%D1%8B.drawio.png)

### 7.2. Новые классы пакета `ru.itmo.graphdb.replication`

| Класс | Назначение |
|---|---|
| `NodeRole` | Перечисление ролей ноды в группе репликации (`MASTER`, `SLAVE`). |
| `ReplicationEntry` | Иммутабельная запись WAL-журнала (`seq`, `command`) и её сериализация в строковый формат `<seq>\t<command>`. |
| `ReplicationLog` | Потокобезопасный журнал мутаций шарда в памяти; поддерживает добавление записей и выборку дельты `getAfter(afterSeq)`. |
| `ReplicatedShardCommandTranslator` | Исполнитель команд реплицируемого шарда. Ведёт WAL на `MASTER`, блокирует запись на `SLAVE`, обрабатывает внутренние команды репликации (`_REPL_POLL`, `_REPL_STATUS`, `_PROMOTE`). |
| `ReplicaSyncWorker` | Фоновый демон-поток на `SLAVE`, периодически вызывающий `_REPL_POLL <appliedSeq>` у `MASTER` и применяющий записи с гарантией идемпотентности. |
| `ShardReplicaGroup` | Управляет парой `Master + Slaves` одного шарда на стороне Router: маршрутизация записи, Round-Robin чтение, автоматический `_PROMOTE` при отказе `MASTER`. |
| `ReplicatedShardedGraphStorage` | Реализация `GraphStorage` поверх `ShardReplicaGroup`, направляющая запросы `SimpleDijkstraPathFinder` на `SLAVE`-ноды. |
| `ReplicatedRouterCommandTranslator` | Маршрутизатор клиентских команд на Router для реплицированного шардированного кластера. |

### 7.3. Внутренний протокол репликации

| Команда | Направление | Назначение |
|---|---|---|
| `_REPL_POLL <afterSeq>` | `Slave -> Master` | Запрос всех записей WAL с номером `seq > afterSeq`. Возвращает строки `<seq>\t<command>` или `UP_TO_DATE`. |
| `_REPL_STATUS` | `Router/Admin -> Node` | Возвращает текущую роль и позицию журнала ноды: `ROLE=<MASTER\|SLAVE> seq=<N>`. |
| `_PROMOTE` | `Router -> Slave` | Останавливает `ReplicaSyncWorker` на реплике, синхронизирует счётчик WAL и переводит ноду в роль `MASTER`. |

---

### 7.4. Тестирование репликации и отказоустойчивости

Тесты расположены в пакете `src/test/java/ru/itmo/graphdb/replication/` и поднимают изолированные экземпляры `DBServer` на случайных свободных портах ОС (`port = 0`):

* **`ReplicationSyncIntegrationTest`** (`masterWritesReplicateToSlaveAndReadsComeFromSlave`):
  * Проверяет запрет прямой записи на `SLAVE` (`ERROR: read-only slave`).
  * Записывает вершины и рёбра в `MASTER`, дожидается синхронизации `SLAVE` через `ReplicaSyncWorker` (`appliedSeq == 5`).
  * Останавливает `MASTER` и убеждается, что `PATH_EDGE` через `ShardReplicaGroup.executeRead(...)` успешно обслуживается с `SLAVE`-ноды.
* **`ReplicationFailoverIntegrationTest`** (`masterCrashTriggersFailoverWithoutDataLossAndNotifiesClients`):
  * Моделирует внезапное падение `MASTER` (`masterServer.stop()`) после записи начального фрагмента графа (`A -> B -> C`).
  * Отправляет новые команды записи (`ADD_NODE D`, `_ADD_EDGE_RAW C D distance 5.0`) и проверяет, что Router автоматически промоутит `SLAVE` в `MASTER`, рассылает клиенту push `MASTER_CHANGED shard=0 new_master=...` и сохраняет все ранее записанные данные (сквозной путь `A -> B -> C -> D` с `Total: 30.0`).

#### Запуск тестов из консоли (Maven)
```bash
# Запуск только тестов репликации и failover (Этап 5)
mvn test -Dtest=ReplicationSyncIntegrationTest,ReplicationFailoverIntegrationTest

# Запуск всех тестов проекта (Этапы 1–5)
mvn test
```

#### Запуск тестов из IntelliJ IDEA
1. Откройте дерево проекта (**Project** `Alt+1`) и перейдите в каталог `src/test/java/ru/itmo/graphdb/replication`.
2. Нажмите правой кнопкой мыши на пакет `replication` (или конкретный класс `ReplicationFailoverIntegrationTest`) и выберите **Run 'Tests in replication'**.

---

### 7.5. Пошаговый запуск кластера с репликацией вручную из IntelliJ IDEA

Ниже приведён сценарий запуска кластера из **2 шардов** (в каждом шарде `1 Master + 1 Slave`), **Router** и интерактивной консоли **ConsoleRepl** для ручной проверки синхронизации и падения узла.

#### Шаг 1. Настройка Run Configurations в IntelliJ IDEA
Откройте меню **Run -> Edit Configurations...**, нажмите **+** -> **Application** и создайте 6 конфигураций (во всех укажите модуль проекта и JRE 17+):

1. **Shard-0-Master**:
  * **Main class:** `ru.itmo.graphdb.network.DBServer`
  * **Program arguments:** `--port 7000 --shard-id 0 --role master`
2. **Shard-0-Slave**:
  * **Main class:** `ru.itmo.graphdb.network.DBServer`
  * **Program arguments:** `--port 7001 --shard-id 0 --role slave --master localhost:7000`
3. **Shard-1-Master**:
  * **Main class:** `ru.itmo.graphdb.network.DBServer`
  * **Program arguments:** `--port 7010 --shard-id 1 --role master`
4. **Shard-1-Slave**:
  * **Main class:** `ru.itmo.graphdb.network.DBServer`
  * **Program arguments:** `--port 7011 --shard-id 1 --role slave --master localhost:7010`
5. **Router**:
  * **Main class:** `ru.itmo.graphdb.router.RouterServer`
  * **Program arguments:** `--port 5555 --shard 0=localhost:7000,localhost:7001 --shard 1=localhost:7010,localhost:7011`
6. **Client-REPL** (если `ConsoleRepl` принимает `host port` или подключается к `localhost:5555`):
  * **Main class:** `ru.itmo.graphdb.client.ConsoleRepl`
  * **Program arguments:** `localhost 5555`

#### Шаг 2. Порядок запуска
1. Запустите по очереди **Shard-0-Master** и **Shard-1-Master** (в консоли появятся сообщения `[shard-0:MASTER] starting` и `[shard-1:MASTER] starting`).
2. Запустите **Shard-0-Slave** и **Shard-1-Slave**.
3. Запустите **Router** (в консоли появится `[router] SHARD_MAP 0=localhost:7000;1=localhost:7010` и `[router] listening on port 5555`).
4. Запустите **Client-REPL**.

#### Шаг 3. Проверка репликации и сценария падения ноды
1. В консоли **Client-REPL** создайте граф:
   ```text
   ADD_NODE Moscow
   ADD_NODE Tver
   ADD_NODE SPb
   ADD_EDGE Moscow Tver distance 180
   ADD_EDGE Tver SPb distance 530
   PATH_EDGE Moscow SPb distance
   ```
   Убедитесь, что маршрут найден (`Total: 710.0`). При этом чтение выполнилось со Slave-нод.
2. **Имитация аварии:** во вкладке **Run** выберите **Shard-0-Master** (или **Shard-1-Master**) и нажмите красную кнопку **Stop** (`Ctrl+F2`).
3. В консоли **Client-REPL** добавьте новый узел и ребро, а затем снова запросите путь:
   ```text
   ADD_NODE Vyborg
   ADD_EDGE SPb Vyborg distance 140
   PATH_EDGE Moscow Vyborg distance
   ```
   Router автоматически выполнит `_PROMOTE` для выжившего Slave-узла упавшего шарда, продолжит работу без потери ранее добавленных вершин (`Moscow`, `Tver`, `SPb`) и построит маршрут длиной `850.0`.
