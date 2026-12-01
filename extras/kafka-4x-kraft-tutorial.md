# Kafka 4.x 与 KRaft：从一条记录到整个集群

本文依据「后端知识库」的 [Kafka 知识地图](https://xiao-ren-wu.github.io/knowledge/Kafka/) 和七个专题整理。原站的例题、参数和命令分散在正文、专题索引和面试表中。这里按学习依赖组织成十二章，用一笔订单的多次状态变化贯穿讲解。文中标作例子的编号、分区数和位点都是为了演算。原文入口保留在各章末尾。

| 学习阶段 | 章节 | 读完应能解释 |
| --- | --- | --- |
| 建立模型 | [1 架构与角色](#ch01) | 一次写入和一次读取分别经过谁？ |
| 理解一份日志 | [2 分区日志与查找](#ch02) · [3 页缓存与清理](#ch03) | 给定位点怎样找到记录？消费过的记录何时消失？ |
| 理解一次写入 | [4 副本与 ISR](#ch04) · [5 分区与攒批](#ch05) · [6 确认与幂等](#ch06) | 客户端收到成功时，有哪些副本持有数据？超时后重发会怎样？ |
| 理解消费结果 | [7 消费进度](#ch07) · [8 顺序与积压](#ch08) · [9 投递语义](#ch09) | 如果处理成功后立即宕机，重启会从哪里继续？ |
| 理解集群故障 | [10 KRaft](#ch10) · [11 监控与排障](#ch11) | 一个节点离线，影响的是消息读写、元数据变更，还是两者？ |
| 检验理解 | [12 故障自测](#ch12) · [原站专题索引](#sources) | 能否用可观察的现象验证自己的判断？ |

<a id="ch01"></a>

## 1. 从一条订单事件认识 Kafka

订单 O-17 先被创建，再被支付。库存服务需要处理两条事件，统计服务也需要读到它们。把事件写入 Kafka 后，两套服务各自拉取，各自记录进度。库存服务暂时离线，事件仍可留在日志里。只要那段日志还在，它恢复后就能接着读。这同时解释了 Kafka 如何让上游异步发送、吸收短时流量高峰，以及让多个应用反复使用同一份事件流。

| 名称 | 在这个例子中做什么 |
| --- | --- |
| Topic | 例如 `orders`，给一类记录一个可订阅的名字。 |
| Partition | 一个 topic 的一条有序日志。增加分区可把写入、存储和消费分散开。 |
| Offset | 记录在某一分区里的逻辑位置。要指定一条记录，须同时给出 topic、分区和 offset。 |
| Producer、Broker、Consumer | 生产者选择分区并发送，broker 保存日志、处理读写，消费者按自己需要的进度拉取。 |
| Consumer Group | 同一个普通消费组的成员分担分区。库存组和统计组各有一套进度。 |
| Controller | 管理集群元数据，例如 broker 的注册状态、分区副本分配和 leader 变更。Kafka 4.x 使用 KRaft 维护这份元数据。 |

一条记录先由生产者序列化，随着所属分区的批次发往该分区的 leader；leader 追加日志，其他副本从它拉取。生产者等待到什么程度取决于确认配置。消费者通过 fetch 读取可见的记录，处理后可提交位点。**生产者收到确认、消费者读到记录、业务处理成功**是三件可以发生在不同时刻的事。

从这里起留意两个范围。**每个分区**有自己的 leader，负责这个分区的数据。**整个 KRaft 控制器组**有一个活动 controller，负责元数据变更。它们可以位于同一台机器，职责仍然独立。第 4 章看前者怎样接管数据，第 10 章看后者怎样取得多数派。

原文：[架构全景与角色分工](https://xiao-ren-wu.github.io/knowledge/Kafka/核心概念与架构/Kafka架构全景与角色分工/)。

<a id="ch02"></a>

## 2. 给定 offset，broker 怎样找到记录

同一订单的状态每变一次就追加一条记录。旧记录保留了变化过程，顺序写也让多个小写入可以合并。一台 broker 上的一个分区副本对应一个日志目录。分区可以一直存在，目录里的文件则分段滚动，只有当前活跃段继续接收新批次。段文件名中的数字表示该段的起始 offset。

| 文件或结构 | 能回答的问题 |
| --- | --- |
| `.log` | 记录实际存在哪？文件里是一批批 record batch；批头记有基准 offset、长度、压缩等信息。批内记录用相对位移表示自己的位置。 |
| `.index` | 从哪个字节位置开始找？它为部分逻辑位移保留采样点，每项把相对 offset 映射到段内字节位置。 |
| `.timeindex` | 已知时间时从哪里找？时间索引先缩小位移范围，再利用位移索引和日志找目标。 |
| 批次校验和 | 读回的批次内容是否损坏？CRC 校验可发现损坏，恢复还需要完整的副本或日志。 |

**手算一次查找。** 假设段的起点依次为 0、100、200，要找 offset 137。先选起点 100 的段，得到相对位移 37。若索引中相邻采样点是 32、48，就从 32 对应的字节位置往后扫。找到覆盖目标位移的批次后，再按批内位移辨认记录。压缩批次仍保有定位所需的批头信息，需要读取批内内容时才解压。经历日志清理后，某个 offset 对应的记录可能已不存在，剩余记录保留原编号。

采样点更密，末尾的顺序扫描就更短，也要付出更大的索引和更新开销。稀疏索引利用的是段内按位移排列这一性质；即使一条消息很大，也不能用“消息大小 × offset”推出它的物理地址。

按时间回放时同样要经过两层定位。先用时间索引找到合适的位移附近，再回到数据文件向前扫描。段级别的索引能缩短查找时间，批次级别的校验能发现损坏，多个分区副本则为故障后的恢复提供数据来源。这三种能力分别回答“在哪”“内容是否完整”“从哪恢复”。

原文：[分区日志与稀疏索引](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/分区日志与稀疏索引/)。

<a id="ch03"></a>

## 3. 消息为什么读得快，磁盘又怎样腾出空间

**写入和刷盘有时间差。** broker 追加的数据通常先进入操作系统页缓存，内核再把脏页刷到磁盘。紧跟生产者的消费者往往能命中这些缓存。broker 进程退出而内核存活，与整机掉电的故障后果不同。要判断能否恢复一条已确认的消息，还得看其他机器上的副本，这就是下一章的问题。

**读取怎样少搬一次数据？** 传统路径会把文件数据复制进应用缓冲区，再交回内核的网络栈。对可以原样传出的日志批次，broker 可以利用 `sendfile` 一类机制从文件向套接字传送，减少经过用户态的复制。顺序追加改善写路径，页缓存减少磁盘读取，零拷贝改善传输路径。需要解密、变换格式或在用户态处理内容时，实际路径会变化。

**段的大小还决定回收粒度。** 达到大小或时间条件时，日志切换到新段。较小的段更早有机会进入清理，也会带来更多文件和索引；过大的段则可能让一批过期记录等待较久。

| 清理策略 | 用订单事件理解它 |
| --- | --- |
| `delete` | 按时间或容量回收符合条件的旧段。适合只需保留一段历史的事件流。 |
| `compact` | 后台按 key 整理旧版本。同一订单可以只留下恢复最新状态所需的值；清理追上之前仍可能看到多个版本。带 key 的空值记录可表示删除。 |
| 两者并用 | 既按 key 整理，又限制保留窗口。读者追溯历史的能力相应受限。 |

例如保留期设为七天，第八天磁盘用量也不一定立刻下降。要依次考虑文件是否已经滚段、后台是否检查到它，以及待删除文件是否已经释放。消费组提交位点本身不会触发这条清理流程。

用日志压缩举例：同一 key 在 offset 20、31、48 各有一个值，后台整理后可能仅保留 48。读取方依然可以拿 20 作为起读位置，得到的是从那里开始仍存在的记录。因而按位移相减得到的是一段位置范围；当日志有空洞时，它未必等于用户实际能读到的记录数。

原文：[零拷贝、页缓存与保留策略](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/零拷贝、页缓存与保留策略/)。

<a id="ch04"></a>

## 4. 一份写入何时算复制成功

以一个分区的三个副本 A、B、C 为例。A 是 leader，B 和 C 主动向它拉取。每个副本都有 **LEO**，表示本地日志末尾的下一个 offset。**ISR** 是当前保持同步的一组副本，成员会随追赶状况改变。**HW** 是已提交数据的上界，普通消费者能读取的记录位于它之前。即使选择读取未提交事务的隔离级别，也不能越过复制的高水位。

假设 A、B 的 LEO 是 53，C 的是 50，三者仍在 ISR 中，且 leader 已掌握相应的复制进度。此时不能仅凭 A 的末端就断言 offset 52 已经对消费者可见。C 追上且进度被确认后，HW 才可能推进到 53。若 C 长时间跟不上，ISR 可能收缩；它恢复并追平后也能重新加入。监控 ISR 既要看副本是否在线，也要看复制是否有进展。

**三个副本能坏几个，要先说清希望保住什么。** 若副本数为 3，生产端用 `acks=all`，最小同步副本数设为 2，三者原本健康时失去一个仍有机会继续确认写入；再失去一个，剩下的副本仍可能有数据，但新的强确认写入不能继续成功。门槛 2 是允许接受这类写入的最小 ISR 大小；当 ISR 中实际有 3 个成员时，不能理解成“任意两个先到就算成功”。

leader 故障时要等待重新选主，客户端也要更新元数据。若只剩落后的副本，强行让它接管意味着缺少的日志尾部有可能永久丢失。这是理解不洁选主（unclean election）的切入点。判断一次故障先列出哪些副本存活、它们复制到了哪儿、当前选主和写入策略允许做什么，再谈可用性。

**看懂一次 ISR 抖动。** follower 不是每收到一条记录就单独发确认，而是不断向 leader 发起复制请求，leader 从后续请求得知它已复制到哪里。一时慢几个 offset 很常见；长时间没有追上，才会触及滞后判定。若低流量分区反复进出 ISR，要同时核对 follower 的抓取等待（`replica.fetch.wait.max.ms`）、允许的滞后时间（`replica.lag.time.max.ms`）和实际磁盘延迟。一次选主后，副本也可能截去与新 leader 不一致的日志尾部，再继续复制。

原文：[复制模型与 ISR](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/复制模型与ISR/)。

<a id="ch05"></a>

## 5. 生产者怎样选分区、攒批和压缩

要让 O-17 的两次变化按写入次序出现，常用订单号作 key。默认分区逻辑先看调用方是否显式指定分区，再看是否有可用于映射的 key；无 key 时客户端可采用粘性选择，让相邻记录更容易攒成批次。依赖 key 保序时，key 的序列化方式、分区数和分配算法都属于约定。扩分区后，新记录可能被映射到另一分区，旧记录仍留在原处。自定义分区器还要自己处理热点和映射兼容问题。

生产者按分区积攒 record batch；发送线程可把发往同一 broker 的多个分区批次放入一次请求。**一个批次属于一个分区，一次请求可以携带多个批次。** 这也是为什么把小流量摊到过多分区，未必能换来更高吞吐。

| 调节项 | 观察什么，怎样解释 |
| --- | --- |
| `batch.size`、`linger.ms` | 前者影响每分区批次大小，后者给尚未攒满的批次一点等待时间。满批可以提前发送。Kafka 4.0 起 `linger.ms` 默认 5 ms，这个数值不代表全链路延迟上限。 |
| `buffer.memory`、`max.block.ms` | 若网络或 broker 发不动，待发批次会挤满缓冲。调用线程可能等待可用空间，超过等待预算则报错。继续扩大缓冲只能延后持续拥塞显现。 |
| `delivery.timeout.ms` | 限定记录进入发送流程后的交付时间预算，要为攒批、等待响应和重试留出空间。业务方还需要检查异步发送最终的成功或失败。 |
| `compression.type` | 压缩针对批次。同一批中的相似数据越多，通常越容易缩小。LZ4、Snappy 着重速度；Zstd、gzip 可在合适的数据上节省更多带宽，需结合 CPU 和延迟测量。 |

同样的每秒记录数，如果请求很多而每批很小，先检查 key 的分布、分区数与批次填充情况；如果批已经很大但响应变慢，再查 broker 和网络。调节一端后要同时比较每批字节数、请求数、吞吐和尾延迟。

原文：[分区选择、批量与压缩](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/分区选择、批量与压缩/)。

<a id="ch06"></a>

## 6. 收到成功、收到超时，各能证明什么

| `acks` | 生产者等待的条件 | 一个可以检验理解的故障 |
| --- | --- | --- |
| `0` | 发送后不等 broker 对写入的确认。 | 请求在途中丢失，调用方拿不到该次写入的 broker 回执。 |
| `1` | leader 本地追加后确认。 | leader 确认后立刻故障，尚未跟上的新 leader 可能缺少这条记录。 |
| `all`（`-1`） | 等待当前 ISR 达到确认条件，同时受 `min.insync.replicas` 约束。 | ISR 萎缩到门槛以下，生产者看到错误，需按交付时间预算处理失败。 |

看一次容易误判的时间顺序：**broker 写入成功 → 响应在网络中丢失 → 生产者等待超时**。超时说明调用方没有拿到确定结果。直接重发可能把完全相同的一批再追加一次。

幂等生产者给批次带上生产者身份、代次和分区内序列号。broker 可以据此辨认同一生产者会话内已处理过的重试批次。开启幂等要求兼容的配置，包括 `acks=all`、允许重试和 `max.in.flight.requests.per.connection ≤ 5`。如果业务代码把同一笔支付当作两个新的发送请求，它们有不同序列号，这层机制会正常接收两次。消费者主动回放也在它的作用范围之外。

事务进一步解决多个写入要一起生效的问题。事务生产者用稳定的 `transactional.id` 建立身份；新的生产者实例取得新代次后，旧实例会被隔离。协调器记录提交或中止的决定，各参与分区写入相应标记。使用 `read_committed` 的读者只交付已提交的事务记录，未完成的事务可能暂时挡住后续读取。为什么还要把**消费进度**纳入事务，等第 7 章定义了进度，再到第 9 章推导。

原文：[幂等、acks 与事务](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/幂等、acks与事务/)。

<a id="ch07"></a>

## 7. 消费组怎样记录进度

假设订单事件主题有三个分区。库存服务和审计服务使用各自的 `group.id`，都能读取这些事件。库存组有两个实例时，可以一个负责两个分区，另一个负责一个。加到四个实例后，仍然只有三个实例能从这个主题分到任务。这是常规消费组订阅下的分配规则。

**从哪里接着读？** 客户端的 `poll()` 取回一批记录后，内存里的读取位置就前移了。供接班实例恢复的位点保存在 `__consumer_offsets`，按消费组、主题和分区区分。假设分区 1 的 80、81、82 已完成，提交 83 表示下次从 83 开始。若 81 仍在运行，即使 82 已完成，也只能安全提交 81。异步处理时如果继续轮询，自动提交可能越过仍在执行的工作。显式提交适合把位点推进与业务成功对齐。同步提交等待结果，异步提交还要处理失败和旧请求重试的顺序。新组没有提交记录，或记录指向已清理的区间时，才由 `auto.offset.reset` 决定起点。

**为什么进程活着，分区却交给了别人？** 成员进出、订阅或分区数改变、心跳中断和过久未调用 `poll()` 都可能改变分配。经典组协议由协调器管理成员，组选出的成员计算分配方案。eager 方式先交回全部分区。采用 CooperativeStickyAssignor 时，成员可保留未被移交的分区，迁移可能分几轮完成。Kafka 4.x 还可选 `group.protocol=consumer`，由服务端协调增量分配。排查慢消费应分别看心跳与两次轮询的间隔。单笔库存操作耗时过长时，先测批次耗时、减小 `max.poll.records`，或让工作线程处理并按分区跟踪完成进度。

[原文 · 消费组、位点提交与 Rebalance](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/消费组、位点提交与Rebalance/)

<a id="ch08"></a>

## 8. 怎样保住分区顺序并追上积压

同一订单先支付、后取消。如果取消先处理，迟到的支付可能把已取消的订单改回待发货。给两条事件使用相同订单号作为 key，在分区规则和数量保持稳定时，它们会进入同一分区。生产端须按业务顺序发送并保证重试时的顺序，消费端则可逐分区串行处理。跨分区并发能提高整体吞吐。如果需要在应用里重排，就要给事件带上版本号，明确序号缺失时等多久、如何补读。多个生产者竞争发送、失败记录旁路后让后续记录先行、扩分区改变 key 的映射，都可能打破业务先后关系。

**看每个分区的 lag 曲线。** 用 `kafka-consumer-groups.sh --bootstrap-server <broker> --describe --group <group>` 查看提交位点和日志末端的差距。突然升高又回落常见于批量导入。持续上升要比较流入速度和处理速度。长时间停在高位且提交无进展，先查慢请求、反复重试与组成员变动。若启用 `read_committed`，未结束的事务还会挡住后续记录的可见性，按日志末端计算的差额可能大于眼下能消费的数量。

**按瓶颈选择动作。** 多个分区都积压且有实例可分担时可扩消费者。只有一个热分区时，先查处理特别慢的订单与下游写入，批写可减少往返。扩分区影响新记录的路由，已有积压仍留在原分区。异步消费应限制工作队列容量，满时 `pause` 相应分区、继续轮询维持成员活性，队列回落后 `resume`。若一条坏记录阻塞同一订单的后续操作，可限制重试次数、保留原事件和失败原因，并决定后续版本是否也应暂缓。延长保留期只能为追赶争取时间，重置位点到末尾则会跳过待处理的数据。

[原文 · 顺序消费与积压处理](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/顺序消费与积压处理/)

<a id="ch09"></a>

## 9. 从重试推导端到端投递语义

拿“把订单状态更新为已支付”做一次故障推演。在消费端先提交位点，再写数据库，若中间断电，这条记录在正常恢复时会被跳过，这体现了**至多一次**的风险。改成先提交数据库事务，再提交位点，若在两者之间断电，新实例会再次处理这条记录。配合生产端可靠写入、足够的日志保留期和失败重试，这条路径可以提供**至少一次**。

重复也可能始于写入端。Broker 已经追加日志，但生产者没收到确认，客户端会重发同一批记录。幂等生产者用生产者标识、epoch 和分区上的序列号识别这类重试。应用重新调用一次发送接口、消费者重新拉取旧位点，或者运维重投一条旧任务，都会带来另一层重复。

**Kafka 内部的恰好一次效果。** 从输入主题读记录，计算结果，开启生产者事务发送到输出主题，并用 `sendOffsetsToTransaction` 把相应输入位点纳入同一事务。提交成功后，读取已提交数据的下游可以看到输出，消费组也能从新位点继续。事务中止时，下游的 `read_committed` 会过滤这次输出，源记录可以重算。进程可以多次运行同一段计算，而提交后对下游可见的结果只生效一次。

**业务副作用如何承受重放？** 为一次具体操作分配稳定的事件 ID，或使用“订单号＋状态版本＋操作类型”。在 MySQL 中可用唯一约束，或在同一数据库事务里登记已处理事件并写业务表。两次写入一起提交，登记冲突时跳过已完成的操作。留存去重记录的窗口须能覆盖允许的重放期。更新状态也可附版本条件，防止旧事件覆盖新版本。外部 HTTP 调用需要对端接受并持久识别同一个幂等键。只在本地记录“已调用”，仍有可能在远端成功、本地尚未记账时再次调用。

[原文 · 投递语义与消息去重](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/投递语义与消息去重/)

<a id="ch10"></a>

## 10. KRaft 如何维持集群元数据

假设有三个 Controller，编号为 1、2、3。管理员创建一个有三份副本的主题时，当前活动 Controller 会把主题、分区及副本分配写进元数据日志。多数投票成员复制这批记录后，记录才能提交。Broker 获取已提交的变更，据此知道自己要承载哪些分区。恢复中的节点可以先加载快照，再回放快照之后的日志。订单支付事件则进入业务主题自己的分区日志。

**一次故障涉及哪场选举？** 假设 Controller 1 原本负责写元数据，失联后，2、3 仍能组成多数派，选出新活动 Controller。选举进入新的任期（epoch），落后的旧任期请求会被拒绝。Controller 1 恢复后需要追上日志。另一个常见场景是业务分区的 Leader Broker 失联。Broker 通过心跳向 Controller 报告存活状态，活动 Controller 根据已知副本状态安排符合条件的副本接任。前一场选举决定谁能提交集群变更，后一场决定客户端向谁读写该分区。

如果三个 Controller 中只有一个可达，元数据更新无法取得多数确认。原有 Leader、ISR 以及网络都健康的业务分区可能继续读写。此时再失去一个业务分区 Leader，就可能因无法完成新的分区选主而中断服务。观察到“旧主题还有流量，新主题却建不出来”时，这条因果链值得先查。

**看清成员与配置。** 静态 quorum 通过每个节点的 `controller.quorum.voters` 指定投票成员和地址。动态 quorum 把成员关系记录在元数据中，`controller.quorum.bootstrap.servers` 提供发现集群的初始地址。新增动态成员时，先让新 Controller 作为观察者同步，再把它加入投票集合。Kafka 4.1 支持把现有静态 quorum 升级为动态 quorum。只编辑地址配置无法完成这次迁移。

在可访问实验 Broker 的 Kafka 命令行环境中执行以下只读检查，地址替换为实际监听地址。

```bash
bin/kafka-features.sh --bootstrap-server localhost:9092 describe
bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --replication
```

第一条看 `kraft.version` 的已确定特性级别，缺失或 0 表示静态，1 及以上表示动态。第二条看活动 Leader 与任期。第三条按节点比较日志进度，连续取样可区分短暂追赶和持续掉队。

**新集群怎样认出自己的节点？** 初始化存储时，属于同一集群的节点使用同一个 cluster ID，各节点用自己的 node ID，日志目录也有自己的身份。部署时可以让一个进程同时担当 broker 和 controller，也可以把两种角色分开部署。磁盘上已有元数据的节点重启时，要沿用它原有的身份和日志。丢盘后的恢复与首次初始化是两种不同的操作。

还要区分两种“动态”。动态 quorum 涉及哪些 controller 有投票权；动态配置涉及某项 broker 或 topic 参数能否在线生效。前者可用上面的成员和复制状态来验证，后者应检查配置作用域、覆盖值和生效方式。比如修改某个主题的保留时间，应查该主题的 `retention.ms`；进程角色、节点标识等启动设置则要按部署计划处理。

[KRaft 协调与选主](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/)。

<a id="ch11"></a>

## 11. 从症状定位故障

假设测试主题叫 `orders`，消费组叫 `inventory`。用户说“订单付款十分钟后库存仍未扣减”，先从事件的 key、发送回执和记录中的分区/offset 确认这一条任务确实已进入 Kafka。随后检查该分区的消费进度、副本状态和业务处理结果。这样可以把一个用户看到的延迟拆成可测量的几段。

```bash
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group inventory
bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
```

**读两次输出。** 假设分区 2 第一次的 `CURRENT-OFFSET` 为 800，`LOG-END-OFFSET` 为 820。一分钟后两者分别为 805 和 900，lag 从 20 增到 95。这一分钟日志末端前进了 80 个位点，已提交位点只前进 5 个。先找组里负责分区 2 的成员，比较同组其他分区，再查处理耗时、下游写入和提交日志。位点差无法直接换算等待时间。即使 lag 为零，仍要拿订单号核对库存处理结果。

| 观察到的现象 | 如何缩小范围 |
| --- | --- |
| 一个分区积压，其他分区正常 | 比较各分区写入增速，检查热点 key，再核对负责该分区的消费者和下游响应时间。 |
| 副本不同步或分区离线 | 对主题描述逐行比较 `Replicas`、`Isr` 与 `Leader`。ISR 成员少于已分配副本时检查落后节点的磁盘与网络。没有可用 Leader 的分区已经无法正常读写。 |
| 生产请求整体变慢 | 用 Broker 的 JMX 指标拆解耗时。请求排队时间上涨时查处理线程与磁盘，等待副本确认时间上涨时查复制链路，同时对照客户端重试和限流时间。 |
| 磁盘使用率持续上升 | 看各日志目录的剩余空间、写入速度、保留配置与清理进度。只有一个节点上涨时，再查分区分布和副本迁移。 |
| 创建主题超时，已有主题仍有流量 | 运行上一章的 quorum 检查，核对多数成员连通性、任期变化和元数据复制进度。 |

**验证恢复。** 记录处置前后的时间窗口、输入速率、消费进度和业务结果。以积压为例，若处理后连续几次看到提交位点追近末端，再确认那笔订单的库存已经扣减，才能说明用户所见的故障确实恢复。

**把图表上的异常落到一个对象。** broker 侧的 `UnderReplicatedPartitions` 说明分区的同步副本数少于已分配副本数；`UnderMinIsrPartitionCount` 进一步指出哪些分区已经低于强确认写入门槛；`OfflinePartitionsCount` 则反映缺少可用 leader 的分区。一个分区可以欠复制但仍在工作。控制面要看活动 controller 数、当前任期和元数据复制差距。客户端单独查发送重试、请求等待和节流时间，避免把配额等待误诊为磁盘慢。

| 诊断问题 | 查看方式 | 能区分什么 |
| --- | --- | --- |
| 消费者真的全部在工作吗？ | `kafka-consumer-groups.sh` 的 `--state`、`--members --verbose`，再看各分区提交进度 | 区分空闲成员、反复重分配、单个处理任务卡住。 |
| 慢在哪一段？ | 按 Produce、FetchConsumer 或 FetchFollower 观察 `RequestQueueTimeMs`、`LocalTimeMs`、`RemoteTimeMs`、`ResponseQueueTimeMs`、`ResponseSendTimeMs` | 分出排队、本机处理、等待其他副本与响应发回的耗时，再选择磁盘、复制或网络指标验证。 |
| 磁盘满在哪里？ | 系统监控先看文件系统，`kafka-log-dirs.sh --describe` 再看副本的目录和大小 | 定位热点副本、分布不均、搬迁或日志回收滞后。 |
| 集群很忙还是有人限速？ | 客户端节流时间、业务配额和副本重分配限速对照看 | 搬迁结束后也要检查限速是否还生效；观察流量和请求耗时能否随之恢复。 |

[Kafka 监控与排障](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/Kafka监控与排障/)。

<a id="ch12"></a>

## 12. 用故障问题检验理解

答题时先说明影响范围，再讲机制，给出成立条件，最后选一项能验证判断的观测。下面八题可以遮住右栏自己回答；答不出时，回到对应章节推演一次。

| 故障问题 | 判断与证据 |
| --- | --- |
| **1. 同一订单的旧状态最后才生效，是 Kafka 把日志排乱了吗？** | 查两条消息的分区号和 offset。扩分区后，同一个 key 可能换了分区。若仍在同一分区，比较追加顺序与业务处理的完成顺序。[回看分区](#ch05) |
| **2. 消费者昨天读完了，今天磁盘仍很满；上月的位点却已越界。这两件事怎样同时成立？** | 消费进度与清理进度独立。先查主题保留策略、当前最早位点和日志段是否已滚动。恢复读取前，确认旧位点还在保留范围内。[回看清理](#ch03) |
| **3. 小消息变慢，立刻增加生产线程会怎样？** | 先对照批次填充程度、队列等待、请求往返和重试。批次未满时调整攒批等待，副本确认慢时检查复制链路。继续增加线程会给后者带来更多排队。[回看发送](#ch05) |
| **4. 处理了 offset 41，提交前进程退出，接班者读哪一条？** | 取决于最后成功持久化的位点。若保存的是 41，接班者会再读 41。处理完它，应提交 42。再用“刚提交就退出”的时序检查业务会不会漏做。[回看消费位点](#ch07) |
| **5. 三副本掉一台还能写，掉第二台却开始报错，应该先查什么？** | 查看实际 ISR 与 `min.insync.replicas`。若写入使用 `acks=all` 且门槛是 2，ISR 剩一份时无法成功确认。每个分区的 ISR 可能不同。[回看复制](#ch04) |
| **6. 同一输入算了两次，Kafka 下游能只看到一次有效输出吗？** | 核对输出与输入位点是否在同一个 Kafka 事务中提交，以及下游是否读已提交记录。把业务结果写往外部系统时，再核对那个系统的幂等约束。[回看投递语义](#ch09) |
| **7. 三个 controller 已失去两个，旧主题仍能读写，集群是否健康？** | 看多数派和元数据提交进度。已有 leader 健康时数据可继续流动，但需要新增分区或重新选主时，控制面可能无法完成操作。[回看 KRaft](#ch10) |
| **8. 四个消费者扩成八个，lag 仍然上涨，加在哪一层才有效？** | 先比较各分区两次采样的流入与提交增量，再对照成员分配。单个热分区无法交给同组多个成员并行读取。若所有分区都慢，则检查下游耗时、批处理和重平衡。[回看积压](#ch08) |

### 配置要成对地读

| 场景 | 一起检查的配置或数值 | 解释方法 |
| --- | --- | --- |
| 生产效率 | `batch.size`、`linger.ms`、`compression.type` | 区分满批触发与等待触发，结合实际批次大小解释压缩收益。 |
| 确认与重试 | `acks`、`min.insync.replicas`、`enable.idempotence` | 前两项决定确认条件，最后一项处理同一生产者的协议级重试。 |
| 消费时间预算 | `max.poll.records`、`max.poll.interval.ms` | 把每批耗时与轮询间隔比较；异步处理还要看工作队列是否有界。 |
| 进度恢复 | `enable.auto.commit`、`auto.offset.reset`、当前提交位点 | 自动提交管进度何时保存；重置策略在没有可用已提交位点时才决定起点。 |
| 事务可见性 | `isolation.level`、HW、LSO | HW 约束已复制区间；未结束事务可能让最后稳定位点 LSO 更靠前，已提交隔离的读者会在相应位置等待。 |
| 清理粒度 | `cleanup.policy`、`retention.ms`、`retention.bytes`、`segment.bytes` | 先区分删除与按 key 压缩，再结合分区大小和切段条件估计磁盘何时下降。 |

原文：[Kafka 面试速查总表](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/)。

<a id="sources"></a>

## 原站专题索引

原站的 20 页包括 1 张总图、7 个专题索引、12 篇正文。十二篇正文的入口分别放在本教程各章。下面保留七个专题索引，方便查原作者整理的配置、例题和交叉引用。

| 原站索引 | 在本教程的位置 | 可回查的内容 |
| --- | --- | --- |
| [核心概念与架构](https://xiao-ren-wu.github.io/knowledge/Kafka/核心概念与架构/Kafka核心概念与架构索引/) | 第 1 章 | 集群角色、单分区的顺序约束、消费与保留的关系。 |
| [存储机制](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/Kafka存储机制索引/) | 第 2、3 章 | offset 定位与分段回收的关系。 |
| [可靠性与投递语义](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/Kafka可靠性与投递语义索引/) | 第 4、9 章 | 副本容错、协议级重试与业务幂等的边界。 |
| [生产者](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/Kafka生产者索引/) | 第 5、6 章 | 发送路径、参数速查和常见误区。 |
| [消费者与消费组](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/Kafka消费者与消费组索引/) | 第 7、8 章 | 处理时间、提交时机、重平衡怎样引发故障。 |
| [高可用与运维](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/Kafka高可用与运维索引/) | 第 10、11 章 | 选主与已有流量的关系，从症状选 CLI。 |
| [面试题](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试题索引/) | 第 12 章 | 分主题复习顺序与卡壳点。 |

### 按问题直达原文

需要原作者的完整算例、参数表或命令输出时，可直接跳到原文对应段落。

| 本地章节 | 原文细目 |
| --- | --- |
| 01 架构 | [使用场景](https://xiao-ren-wu.github.io/knowledge/Kafka/核心概念与架构/Kafka架构全景与角色分工/#一消息系统的两类定位) · [角色分工](https://xiao-ren-wu.github.io/knowledge/Kafka/核心概念与架构/Kafka架构全景与角色分工/#二kafka-的核心角色与职责边界) · [主题与分区](https://xiao-ren-wu.github.io/knowledge/Kafka/核心概念与架构/Kafka架构全景与角色分工/#三topic-与-partition数据如何切分) · [一条记录的路径](https://xiao-ren-wu.github.io/knowledge/Kafka/核心概念与架构/Kafka架构全景与角色分工/#四一次完整的-produce--consume-生命周期) · [控制面概览](https://xiao-ren-wu.github.io/knowledge/Kafka/核心概念与架构/Kafka架构全景与角色分工/#五kraft-架构全貌) · [与旧架构的区别](https://xiao-ren-wu.github.io/knowledge/Kafka/核心概念与架构/Kafka架构全景与角色分工/#六与-zookeeper-时代架构的差异) · [自测](https://xiao-ren-wu.github.io/knowledge/Kafka/核心概念与架构/Kafka架构全景与角色分工/#七面试高频追问) |
| 02 日志 | [追加模型](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/分区日志与稀疏索引/#一为什么用追加写日志) · [段文件清单](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/分区日志与稀疏索引/#二分区目录与段文件的物理结构) · [批头与记录](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/分区日志与稀疏索引/#三消息在段文件中的物理布局) · [索引采样](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/分区日志与稀疏索引/#四稀疏索引与二分查找) · [位移查找算例](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/分区日志与稀疏索引/#五offset-到物理位置的定位流程) · [校验与恢复](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/分区日志与稀疏索引/#六校验与损坏检测) · [自测](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/分区日志与稀疏索引/#七面试高频追问) |
| 03 I/O 与清理 | [写入路径](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/零拷贝、页缓存与保留策略/#一broker-写路径为什么可以零拷贝) · [普通读取与 sendfile](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/零拷贝、页缓存与保留策略/#二sendfile-与常规-io-路径对比) · [缓存与故障](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/零拷贝、页缓存与保留策略/#三依赖操作系统页缓存的后果) · [滚段](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/零拷贝、页缓存与保留策略/#四段文件切分策略) · [删除与压缩](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/零拷贝、页缓存与保留策略/#五delete-与-compact-两种清理方式) · [回收时间线](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/零拷贝、页缓存与保留策略/#六文件删除与磁盘回收的时机) · [自测](https://xiao-ren-wu.github.io/knowledge/Kafka/存储机制/零拷贝、页缓存与保留策略/#七面试高频追问) |
| 04 复制 | [副本进度](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/复制模型与ISR/#一三个变量leohwisr) · [水位算例](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/复制模型与ISR/#二hw-是怎么算出来的) · [副本追赶](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/复制模型与ISR/#三follower-追赶isr-收缩与扩张) · [重新选主](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/复制模型与ISR/#四leader-崩溃后的重新选主与写入空窗) · [落后副本接管的代价](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/复制模型与ISR/#五unclean-选举可用性与一致性的硬取舍) · [写入门槛](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/复制模型与ISR/#六mininsyncreplicas同时卡住写入与可见性) · [容错推演](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/复制模型与ISR/#七副本数不等于容错数) · [自测](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/复制模型与ISR/#八面试高频追问) |
| 05 发送 | [分区决策](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/分区选择、批量与压缩/#一partitioner-如何决定目标分区) · [自定义路由](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/分区选择、批量与压缩/#二自定义分区器的代价) · [key 与顺序](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/分区选择、批量与压缩/#三消息-key-与顺序性的绑定关系) · [攒批参数](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/分区选择、批量与压缩/#四批量发送batchsize-与-lingerms-的权衡) · [压缩算法](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/分区选择、批量与压缩/#五压缩算法选择) · [批量与压缩的组合](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/分区选择、批量与压缩/#六压缩与批量的耦合关系) · [自测](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/分区选择、批量与压缩/#七面试高频追问) |
| 06 确认 | [确认档位](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/幂等、acks与事务/#一acks-三档的可靠性与吞吐阶梯) · [重试窗口](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/幂等、acks与事务/#二幂等生产者解决了什么) · [序列号](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/幂等、acks与事务/#三pid--序列号的去重原理) · [幂等约束](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/幂等、acks与事务/#四幂等的前提条件与失效场景) · [事务提交过程](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/幂等、acks与事务/#五事务生产者的两阶段提交) · [读取隔离](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/幂等、acks与事务/#六read_committed-隔离级别) · [能力边界](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/幂等、acks与事务/#七幂等与事务的边界) · [自测](https://xiao-ren-wu.github.io/knowledge/Kafka/生产者/幂等、acks与事务/#八面试高频追问) |
| 07 消费进度 | [成员分配](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/消费组、位点提交与Rebalance/#一消费者组与分区分配) · [位点保存](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/消费组、位点提交与Rebalance/#二位点存在哪以什么粒度提交) · [自动提交窗口](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/消费组、位点提交与Rebalance/#三自动提交的陷阱) · [分配触发条件](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/消费组、位点提交与Rebalance/#四rebalance-的触发时机) · [整组撤销](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/消费组、位点提交与Rebalance/#五eager-协议stop-the-world-的代价) · [增量交接](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/消费组、位点提交与Rebalance/#六协作式-rebalance-协议) · [轮询超时](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/消费组、位点提交与Rebalance/#七maxpollintervalms-与消费线程的生死) · [自测](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/消费组、位点提交与Rebalance/#八面试高频追问) |
| 08 顺序与积压 | [顺序的范围](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/顺序消费与积压处理/#一顺序保证的粒度全局顺序与分区顺序) · [全局有序的成本](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/顺序消费与积压处理/#二为什么全库有序代价极高) · [串行与并行](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/顺序消费与积压处理/#三实现分区顺序的两种做法) · [乱序原因](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/顺序消费与积压处理/#四四种破坏分区顺序的做法) · [单分区瓶颈](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/顺序消费与积压处理/#五单线程消费的吞吐瓶颈加消费者为什么不解决问题) · [流量控制](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/顺序消费与积压处理/#六批量延迟与背压) · [解读 lag 曲线](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/顺序消费与积压处理/#七消费积压的判定指标) · [应急选择](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/顺序消费与积压处理/#八应急处理手段与取舍) · [自测](https://xiao-ren-wu.github.io/knowledge/Kafka/消费者与消费组/顺序消费与积压处理/#九面试高频追问) |
| 09 投递 | [三种语义](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/投递语义与消息去重/#一三种投递语义的准确含义与判定标准) · [收发组合](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/投递语义与消息去重/#二语义是组合出来的生产端--消费端) · [重复的时序](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/投递语义与消息去重/#三为什么-kafka-的默认路径是-at-least-once) · [五种重放来源](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/投递语义与消息去重/#四重复从哪来五个具体场景) · [生产端判重](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/投递语义与消息去重/#五幂等生产者解决了什么没解决什么) · [事务边界](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/投递语义与消息去重/#六exactly-once-的三件套与作用域边界) · [业务去重方案](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/投递语义与消息去重/#七端到端去重的三种模式对比) · [自测](https://xiao-ren-wu.github.io/knowledge/Kafka/可靠性与投递语义/投递语义与消息去重/#八面试高频追问) |
| 10 KRaft | [架构演进](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/#一kraft-为什么取代-zookeeper) · [Raft 角色](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/#二raft-的角色与术语) · [日志与快照](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/#三元数据日志记录什么怎么回放) · [仲裁与初始化](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/#四controller-quorum-与引导选举) · [任期与隔离](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/#五任期与-epochfencing-的真正机制) · [节点注册和心跳](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/#六broker-注册与心跳两个独立的故障域) · [失去多数派](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/#七controller-不可用时的系统边界) · [配置管理](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/#八静态配置与动态配置) · [两类选主](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/#九两处leader必须分清) · [成员变更](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/KRaft协调与选主/#十故障场景与成员变更) |
| 11 排障 | [指标归属](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/Kafka监控与排障/#一监控指标分层与数据源) · [消费延迟](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/Kafka监控与排障/#二消费者积压与-lag) · [欠复制与离线](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/Kafka监控与排障/#三urp-与离线分区) · [请求耗时拆解](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/Kafka监控与排障/#四请求链路服务端网络还是客户端) · [容量与限速](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/Kafka监控与排障/#五磁盘容量与节流) · [控制面信号](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/Kafka监控与排障/#六元数据与-controller) · [症状决策表](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/Kafka监控与排障/#七排障决策表) · [命令行工具](https://xiao-ren-wu.github.io/knowledge/Kafka/高可用与运维/Kafka监控与排障/#八官方-cli-工具链) |
| 12 复习 | [组织答案](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#一答题总纲四段式与三条纪律) · [主题提纲](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#二六主题一句话结论) · [架构题](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#三架构与角色速查) · [存储题](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#四存储与页缓存速查) · [发送题](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#五生产者速查) · [消费题](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#六消费者与消费组速查) · [复制题](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#七复制与-isr速查) · [投递题](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#八可靠性与投递语义速查) · [选主题](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#九kraft-与选主速查) · [排障题](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#十监控与排障速查) · [易错问题](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#十一高频陷阱题错答与正解) · [默认值适用版本](https://xiao-ren-wu.github.io/knowledge/Kafka/面试题/Kafka面试速查总表/#十二配置默认值口径速查) |
