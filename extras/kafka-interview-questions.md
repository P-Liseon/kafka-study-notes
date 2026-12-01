# Kafka 面试：从客户端请求到 broker 状态

支付服务发出了一笔 20 元的付款，Kafka 回调成功，统计日报却没有加上这 20 元。面试时先问一句：**这个“成功”是谁回复给谁的？** 分区 leader 回复生产者，表示本次写入满足了确认条件；消费组协调器回复消费者，表示它记住了恢复位置；银行或业务数据库确认入账，又是另一件事。分清这三个回执，后面的顺序、丢失、重复和积压就能接在同一条线上。

全文沿用一笔支付。主题是 `payments`，订单 key 是 `order-17`，付款事件号是 `pay-735`。假设它进入分区 P1，由 broker 2 担任 leader，取得 offset 100。统计程序属于普通消费组 `stats`。机制以 Apache Kafka 4.3 的 Java 客户端和 KRaft 集群为例，最后三题回到 PaiSmart 的实际代码。本地 Compose 使用 Kafka 3.9.0。[Kafka 设计文档](https://kafka.apache.org/43/design/design/) · 项目部署配置（PaiSmart 工程中的 `docs/docker-compose.yaml`）

| 阅读顺序 | 客户端要回答什么 | 服务端要回答什么 |
|---|---|---|
| [一、架构与选型 · Q01–03](#architecture) | 生产者和消费者分别向谁发请求？新加审计程序怎么读历史？ | 谁管元数据、谁存记录、谁记消费进度？ |
| [二、发送、顺序与吞吐 · Q04–07](#producer) | 谁选分区、攒批、编序和重试？ | 谁分配 offset、验序、识别重复批次？ |
| [三、存储、复制与切主 · Q08–10](#storage) | 读 offset 100 会得到什么？收到 ACK 后能承诺什么？ | 如何从日志段定位数据？leader 怎样知道 follower 追上了？ |
| [四、拉取、提交与交接 · Q11–15](#consumer) | 读到了哪里，做完了哪里，应该提交哪里？ | 如何分配分区、保存位点、让下一位成员接手？ |
| [五、丢失、重复与事务 · Q16–19](#delivery) | 哪些工作要补发、重做或去重？ | 哪些事情 Kafka 能确认，哪些结果需要业务库证明？ |
| [六、线上排障 · Q20–23](#operations) | 是业务慢、发送慢，还是位点提交慢？ | 是分区倾斜、副本落后，还是请求排队？ |
| [七、PaiSmart 上传链路 · Q24–26](#project) | 上传接口和监听器各在哪一步返回？ | Kafka 中存了什么，文档能否检索又该去哪里确认？ |

<a id="architecture"></a>

## 一、架构与选型：一条消息会和哪些角色打交道？

### Q01　请画出一次“发送付款、更新日报”的完整流程。每个箭头两端分别是谁？

先画三条泳道。左边是支付服务的 Java 生产者，右边是统计服务的 Java 消费者，Kafka 服务端放在中间。**客户端**指嵌在业务进程里的 Kafka 库。即使生产者和监听器恰好在同一个 Spring Boot 进程，它们仍然是两种客户端，要分别通过网络与 Kafka 交互。

```text
支付服务里的 Producer           Kafka 服务端                         统计服务里的 Consumer
    │── Metadata ──────────→ 任一可达 broker                          │
    │←─ P1 的 leader 地址 ──────┘                                    │
    │── Produce(pay-735) ──→ broker 2：P1 的 leader                  │
    │                         ↑ 其余两个副本主动 Fetch，复制 P1       │
    │←─ Produce 响应 ──────────┘                                     │
    │                       P1 的 leader ←──── Fetch(P1, 100) ───────│
    │                                    ──── 记录 100 ────────────→│──→ MySQL 日报入账
    │                       stats 协调器  ←──── OffsetCommit(101) ────│
    │                                    ──── 提交结果 ────────────→│
```

这里假设普通非事务记录、默认从 leader 读，消费组已完成分配，并且统计程序在业务成功后手动提交。图上 follower 的 Fetch 复制的是副本，右边 Consumer 的 Fetch 取的是业务数据。组协调器由某台 broker 承担，它与 P1 的 leader 可以在不同机器上。

| 走到哪一步 | 客户端手里有什么 | Kafka 端已经知道什么 | 若此刻进程退出 |
|---|---|---|---|
| `send` 正常入队，尚无确认 | 生产者拿到 Future，批次可能仍在内存 | leader 可能还没看见这条记录 | 没有持久待发记录，应用可能无法补发 |
| `acks=all` 成功，回调给出 P1/100 | 生产者知道本次写入的位置 | P1 已达到配置要求的复制条件 | 统计组即使还没启动，也可稍后在保留期内拉取 |
| `poll` 返回 100，日报已入账，尚未提交 101 | 业务库能查到 `pay-735` | 协调器仍可能记着 100 | 新成员重读 100，日报要能识别同一笔支付 |
| 组成功提交 101 | 消费者拿到了本次提交的结果 | 协调器记下 `stats / payments / P1 → 101` | 正常恢复从 101 接续；其他组仍有各自的进度 |

**面试时的一分钟回答。** “生产者先发现 leader，把记录按分区攒批后发给它。leader 校验并追加，follower 复制，达到确认条件就回包。消费者从被分配的分区拉取，在业务库完成处理，再把下一位置交给组协调器。判断一次故障，我会先指出哪一个请求已经成功、哪一个还没有回执。” [生产者 API](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html) · [消费者 API](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

### Q02　三台 broker，建 topic 时只连 broker 1，为什么消息会写到 broker 2？

**客户端把 `bootstrap.servers` 当作入口。** 建主题的 Admin 客户端和写消息的 Producer 都可以从 broker 1 开始发现集群。生产者拿到主题元数据后，先确定记录属于 P1，再直连元数据中 P1 的 leader。如果明确手工指定某分区的副本列表为 `[1]`，这个分区才只有 broker 1 上的一份，broker 1 离线时便没有其他副本可接任。

**服务端按分区分配职责。** 假设 `payments` 有 3 分区、每分区 3 副本，组内统计实例 A、B 与单独的审计组可以这样工作。三个分区总共有九份副本，每行只存自己分区的日志。

| 分区 | 接收 Produce 的 leader | 从 leader 拉取的 follower | 统计组 stats | 审计组 audit |
|---|---|---|---|---|
| P0 | broker 1 | broker 2、3 | 实例 B | 实例 C |
| P1 | broker 2 | broker 1、3 | 实例 A | 实例 C |
| P2 | broker 3 | broker 1、2 | 实例 A | 实例 C |

**追问：三个 controller 还活着两个，P1 就一定能写吗？** KRaft 的 active controller 管理分区分配和 leader 变更，controller 多数派保证元数据能够继续提交。生产写入还要单独看 P1 的 leader 和该分区的同步副本数。比如 controller 多数派正常，P1 却只有一份同步副本，`min.insync.replicas=2` 的全确认写入仍会失败。现场用 `bin/kafka-topics.sh --bootstrap-server broker1:9092 --describe --topic payments` 查看各分区的 `Leader`、`Replicas` 和 `Isr`。[KRaft](https://kafka.apache.org/43/operations/kraft/) · [主题描述和副本管理](https://kafka.apache.org/43/operations/basic-kafka-operations/)

### Q03　RabbitMQ 和 Kafka 都能异步处理，为什么选 Kafka？

我会向面试官确认两件事：**统计算完了，审计组明天才上线，它还要读昨天的支付吗？如果统计停两小时，审计能否独立前进？** 这两个问题可以从消费程序的要求一直答到服务端的存储模型。

| 业务怎么用 | 客户端怎样工作 | 服务端为什么支持 |
|---|---|---|
| 多个下游各读一份历史，修复代码后还要重算 | 统计和审计用各自的 `group.id` 订阅，独立提交或选择回放起点 | Kafka 保留分区日志。某一组提交进度后，其他组仍可在保留范围内读取同一记录 |
| 一份任务交给一个工人，完成后逐条确认，需要灵活路由 | RabbitMQ 常规队列的工人接收投递，处理成功后 ACK | exchange 按绑定路由到队列。消息在原队列确认并移除后，今天新建的队列收不到昨天的那次投递 |

如果两者都满足功能，再用实际峰值、消息体积、延迟目标、保留成本和团队运维经验选。RabbitMQ Streams 同样支持按位置回放，因此我会说明比较的是哪种队列。PaiSmart 当前只有一个文档处理组，项目里的选择和容量边界见 Q24。[Kafka 设计](https://kafka.apache.org/43/design/design/) · [RabbitMQ 队列](https://www.rabbitmq.com/docs/queues) · [RabbitMQ Streams](https://www.rabbitmq.com/docs/streams)

<a id="producer"></a>

## 二、发送一笔支付：生产者怎样把有顺序的记录交给分区 leader？

### Q04　把订单号放在 key，付款和退款就会按顺序入账吗？

支付服务发出 `new ProducerRecord<>("payments", "order-17", paymentJson)`。在本例中，key 是订单号，value 里有金额 20 元和事件号 `pay-735`。**分区由生产者选择，offset 由分区 leader 分配，业务事件号由支付服务生成。** 这三件事分别解决路由、定位和识别同一笔支付的问题。

客户端先把 key 序列化。在未显式指定分区、采用默认按 key 路由且分区数稳定的条件下，相同的 key 字节会选到同一分区。假设这次算出 `payments/P1`，生产者就把目标分区写进 Produce 请求，直连其 leader。broker 按请求中的分区追加，给这笔支付分配 offset 100。只要记录仍在保留范围内并对它可见，第二天审计组就能从 P1/100 读取这次写入。

**若又用同一 key 调用一次 `send` 呢？** 即使正文也相同，两次独立发送仍可占两个 offset。若第二条是合法退款，它和付款应有各自的事件号。若两条都是对 `pay-735` 的补发，消费端要凭同一事件号保护入账。扩分区后同一 key 还可能被映射到别处分区。订单有严格时序要求时，还要约束事件发布先后及消费执行顺序。[生产者分区配置](https://kafka.apache.org/43/configuration/producer-configs/)

<a id="producer-workflow"></a>

### Q05　沿流程图走一次：从 send 到 ACK，两端到底做了哪些事？

![Kafka 生产者工作流程，从调用线程、累加器和 Sender 到分区副本和消费组](../assets/kafka-producer-workflow.png)

| 时刻 | 客户端正在做什么 | broker 已经知道什么 |
|---|---|---|
| ① 应用调用 `send` | 业务线程执行拦截器 `onSend`，取得所需元数据，序列化并选定 P1。随后向 `RecordAccumulator` 中 P1 队尾的 `ProducerBatch` 追加，装不下就另开一批。成功入队后，调用方可以拿到 Future。 | 即使 broker 刚回复过元数据请求，这笔支付仍可能只在客户端内存里。第一次等待元数据、缓冲区耗尽等待空间，都可能让调用 `send` 的线程阻塞，受 `max.block.ms` 约束。 |
| ② 后台发请求 | `Sender` 从各分区队首取就绪批次，按目标 leader 所在节点组装 `ProduceRequest`，交给 `NetworkClient` 和 `Selector` 驱动网络读写。 | 一个批次只装一个分区的记录。若两个分区的 leader 在同一 broker，它可以在一个请求里收到两个分区各自的批次，分别校验和处理。 |
| ③ 收到并追加 | 客户端继续跟踪已取出的批次和各连接尚未完成的请求。 | leader 在 P1 的日志中校验、追加并分配 offset。follower 主动 Fetch 并复制，后续 Fetch 所带位置反映它追到了哪里。以 `acks=all` 为例，达到复制确认条件后，由 leader 所在 broker 返回响应。 |
| ④ 逐条完成 | Sender 按响应中的分区结果完成成功批次，通知每条记录的 Future 或回调。另一个分区若遇到可重试错误，可在预算内单独重试。 | 同一请求可有多个分区结果。P1 成功应答时，统计程序甚至可能还没启动。 |

图中有两种“在途”。Sender 按**分区**跟踪取出的批次，网络层按**连接**跟踪已发出且未完成的请求。因此三次 `send` 可以合成两个批次、一个网络请求，最后仍分别触发三条记录的回调。正常成功回调通常在生产者 I/O 线程执行，在回调里慢查数据库会拖慢其他请求。[Java 生产者 API](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html) · [Sender 组织请求](https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L888) · [按连接追踪请求](https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/InFlightRequests.java) · [批次如何完成逐条回调](https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerBatch.java#L297)

**把图中 broker 的那个方框放大。面试官问：“我的 Future 还没完成，broker 里的线程在等什么？”** 一笔 `acks=all` 写入在服务端可以经历三种状态，三者在生产者一侧都可能表现为“还没收到回复”。

1. **请求还在排队。** broker 的网络线程收到 Produce 并交给请求处理线程。此时客户端已经发出，P1 的日志可能还没有变化。处理线程进入 `KafkaApis.handleProduceRequest`，核对权限和请求内容，把允许写入的分区批次交给副本管理器。
2. **leader 已经追加，副本确认还没到。** `ReplicaManager` 走本地分区日志的追加路径。如果还要等同步副本越过所需 offset，就登记一个 `DelayedProduce`。这使处理线程可以继续处理其他请求，原来的 Produce 响应暂时留待完成。
3. **条件满足，要把结果送回去。** follower 的后续 Fetch 更新复制进度，服务端可以重新检查待完成的写入，达到条件后生成含各分区结果的响应。如果回包在路上丢了，日志可能已经写好，生产者仍然无法从这一次等待区分“没写”和“写了没回”。这正是 Q06 需要 PID 与序列号的原因。[KafkaApis 的 Produce 入口](https://github.com/apache/kafka/blob/4.3.1/core/src/main/scala/kafka/server/KafkaApis.scala#L373) · [ReplicaManager 追加与延迟响应](https://github.com/apache/kafka/blob/4.3.1/core/src/main/scala/kafka/server/ReplicaManager.scala#L812)

**顺着图看到消费者。** 统计程序订阅 `payments`、获得 P1，拉取并处理 100。假设此前的记录都已处理，它可以在入账成功后向本组协调器提交下一位置 101。生产者等待的是 **Produce 响应**，消费者提交进度等待的是 **OffsetCommit 响应**，支付是否入账要查业务库。问“成功了吗”，先讲清是哪一次操作。

<a id="ordering"></a>

### Q06　A 批超时，B 批已经发出，为什么分区里还能维持顺序？

先固定条件：同一个幂等生产者按业务顺序发送，两批都进 P1。假设客户端已取得生产者身份 `PID=7`、代次 `epoch=2`。A 有两条，第一条是付款 `pay-735`；B 的第一条是随后发生的退款。生产者在首次取出新批次时给 A 设置起始序列号 40，A 因此覆盖 40、41，B 从 42 开始。序列号（SN）由客户端按分区推进；P1 上所有生产者的记录则共用一串 offset。即使 A 得到 100、101，若其他生产者中途写入，B 也可能得到 108。[客户端给批次设置序列号](https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L903)

leader 在 P1 内按 PID 记住 epoch、最近接受的批次序列范围及位置。假设它先前接受到 SN 39，两种现场在生产者日志里都可能只看到“A 超时”。

| 现场 | broker 如何处理 B 和重试的 A | 客户端如何恢复 |
|---|---|---|
| A 没有追加，B 先来 | 期望 40，B 却从 42 开始，leader 拒绝有缺口的 B，日志暂时停在原处。 | 允许重试时，Sender 按已有序列重新入队，让更早的 A 先恢复。若两批最终都成功，先追加 A，再追加 B。 |
| A 已追加，ACK 丢失 | leader 已接受到 41，可以接上 B 的 42。随后 A 再来，若匹配近期保存的同一批次，它可返回 A 原来的写入位置。 | A 的协议重试沿用原 PID、epoch 和序列范围，日志中只留一份 A。应用重新构造记录再调一次 `send` 会分到新序号。 |

**如果面试官追到源码，分别看三个位置。** 第一，多个应用线程同时追加时，累加器对单个分区队列加锁，锁能决定谁先入队，业务仍要确保付款先于退款发布。第二，重试批次带着原来的 `baseSequence` 插回队列，Sender 在再次发送前会顾及同一分区更早的在途序列。第三，leader 在本分区的追加过程中分配 offset 并核验生产者状态。仅凭 SN 比末尾小还不足以返回旧结果，必须能与近期接受过的批次范围匹配。即使 TCP 保证一次连接内字节有序，A 第一次写失败、B 成功、A 随后重试仍是三次追加尝试，顺序问题发生在这里。[累加器入队和重试](https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L496) · [leader 的追加和重复批次检查](https://github.com/apache/kafka/blob/4.3.1/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java#L1398)

**为什么可以有多个请求同时在途？** 正常幂等路径用序列校验和批次识别维持顺序。Kafka 4.3 要求 `acks=all`、`retries>0`、`max.in.flight.requests.per.connection<=5`，broker 为分区中的每个生产者保留最近五批元数据。关闭幂等并允许多个请求在途，A 首次失败时 B 可以先写入，再补上 A。把在途上限降为 1 能避免这种超车，丢 ACK 后仍可能重写。两个独立生产者各有序列，或消费线程池让退款先完成，均须额外维护订单状态转换。[broker 批次验序](https://github.com/apache/kafka/blob/4.3.1/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerAppendInfo.java#L156) · [broker 记住哪些批次](https://github.com/apache/kafka/blob/4.3.1/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateEntry.java) · [幂等与在途配置](https://kafka.apache.org/43/configuration/producer-configs/)

<a id="performance"></a>

### Q07　为什么 Kafka 吞吐高？把 batch.size 翻倍，线上会更快吗？

| 哪段成本最高 | 客户端与 broker 怎样配合 | 从哪里看效果 |
|---|---|---|
| 小请求太多 | 生产者按分区攒批、按节点合并请求，broker 一次收取多条并按分区顺序追加。按批压缩还能减少网络和存储字节。 | 看平均批次字节数、每请求记录数、带宽和 CPU。逐条 `send().get()` 会压缩攒批机会；已压缩的正文再压缩，CPU 代价可能超过收益。 |
| 读写频繁 | broker 顺序追加利用操作系统页缓存。跟着日志末尾读的客户端容易命中热页。支持的本地明文传输路径可用 `transferTo/sendfile`，减少日志字节在内核与 JVM 间往返。 | 冷历史回放仍可能触发磁盘读取。Kafka 4.3 的 TLS 路径在用户态加密，不走上述明文零拷贝路径。 |
| 单节点饱和 | 多个分区的 leader 分布在不同 broker，生产者可并行向它们写入，普通消费组也可按分区分工。 | 按分区看流量和各 leader 的负载。若几乎全是同一热 key，扩容后旧热点仍可能留在一个分区。 |

**现场怎么回答调参题？** 固定记录大小、确认策略、副本数和压缩方式，再对比成功吞吐与 P99 延迟。若一秒只有一笔支付，增大 `batch.size` 并不会凭空多出可一起发送的记录；延长 `linger.ms` 却可能让这一笔等得更久。若客户端批次已经够大而 broker 正忙着从磁盘读冷数据，下一步应转查磁盘读吞吐和延迟。[Kafka 的批处理、页缓存与零拷贝设计](https://kafka.apache.org/43/design/design/)

<a id="storage"></a>

## 三、数据写到哪里，什么时候能确认，换主后还能不能读？

沿用支付事件 `pay-735`，金额 20 元，写入 `payments/P1`。broker 2 是 P1 的 leader，broker 1、3 是 follower。先确定这条记录在日志里的地址，再用它推演客户端什么时候能收到确认、故障后哪一份日志能接班。

### Q08　消费者要从 P1 的 offset 100 读。客户端给出什么，broker 怎样找到记录？

**客户端给出逻辑位置。** 生产者把记录发给 P1 的 leader，由 leader 追加并分配 offset。生产者收到成功的写响应后（例如使用 `acks=all`），可以得到 `payments/P1/100`。之后，消费客户端在 Fetch 请求中带上 P1 和起始 offset 100。即使没有支付事件号，broker 也能按这个坐标返回一批日志数据。反过来，手里只有 `pay-735`，Kafka 的 offset 索引无法直接按这个业务字段查询。

**broker 怎样把逻辑位置换成磁盘位置？** 每个分区副本将本地日志切成段。段内的 `.log` 存记录批次，`.index` 按 offset 建稀疏索引，`.timeindex` 帮助按时间定位。假设 P1 日后已有起始 offset 为 0、1000、2000 的三个段，客户端要从 **1357** 读：

1. broker 找到不大于 1357 的最大段起点 1000，得到段内相对 offset 357。
2. 假设在 `.index` 二分查到不超过 357 的最近索引项 `(320, 8192)`。broker 从该段 `.log` 的第 8192 字节附近向后扫描批次头，定位覆盖目标位置或其后的批次。这样既免去全文件扫描，也无需为每条消息都建索引。
3. broker 返回记录批次，消费客户端解包，把从请求位置开始、符合隔离级别的记录交给应用。不同记录长度可变，因此不能把 1357 当作文件字节位置。[OffsetIndex 查找实现](https://github.com/apache/kafka/blob/4.3.0/storage/src/main/java/org/apache/kafka/storage/internals/log/OffsetIndex.java) · [FileRecords 批次查找](https://github.com/apache/kafka/blob/4.3.0/clients/src/main/java/org/apache/kafka/common/record/internal/FileRecords.java)

**追问：统计组提交了 101，明天审计组还能读 100 吗？** 提交 101 更新的是统计组的恢复位置。审计组能否读 100，取决于 P1 还保留哪些日志。`cleanup.policy=delete` 按时间或容量清理旧段，`retention.bytes` 按分区计算。如果最早可读位置已到 130，请求 100 会越界，消费客户端依 `auto.offset.reset` 决定新起点或报错。`compact` 则会异步清理同 key 的旧值，形成 offset 空洞；若 100 仍在日志范围内但那条记录已清理，客户端可以从下一条可见记录继续。同一主题设为 `compact,delete` 时，两类清理规则都会影响历史。审计要追溯每一次付款和退款，保留策略就得覆盖这段历史。[主题清理与保留配置](https://kafka.apache.org/43/configuration/topic-configs/)

<a id="replication"></a>

### Q09　生产者配了 acks=all，三副本、最小 ISR 为 2。是谁在等谁？

**客户端只向 leader 写，leader 根据副本进度决定何时应答。** `acks=0` 时生产者不等 Produce 回包，`acks=1` 时 leader 本地追加即可回包，`acks=all` 时 leader 要等同步副本集合（ISR）满足复制确认条件。设 P1 的 ISR 稳定为三台，`min.insync.replicas=2`，三份副本原先都写到 99，接下来推演一条普通非事务记录。

| 此刻发生什么 | broker 2 如何判断 | 客户端能知道什么 |
|---|---|---|
| broker 2 追加 `pay-735` 到 100 | 它自己的日志末端位置 LEO 已到 101，高水位 HW 仍是 100。两者都用“下一位置”表示。 | `acks=1` 可以成功。此时消费者 Fetch 仍只能读到小于 100 的记录。 |
| broker 1、3 各自从 100 发 Fetch | leader 将记录发给它们，仅从这次发包还无法判断对方是否已追加。 | `acks=all` 的生产者继续等，由 broker 2 负责跟踪。 |
| broker 1、3 追加后，下一轮分别从 101 拉取 | leader 知道两份 follower 均已越过 100。三份同步副本都到 101，HW 可以推进到 101。 | broker 2 可以返回成功，此时消费者也能拉到 100。统计组是否已把 20 元计入日报，仍须查业务结果。 |

这里还有两个不同的“完成”。副本追加可以先进入操作系统页缓存，收到成功 ACK 并不要求每台机器都为这一条记录单独执行一次物理刷盘。消费程序处理完成后提交 101，也属于另一条请求，将由消费组协调器保存组进度。

**为什么只配了 2 却还等第三份？** 最小 ISR 决定允许成功写入的下限。稳定 ISR 有三台时要等三份；若 broker 3 长时间不再拉取或持续追不上，被移出 ISR，余下的 1、2 仍可完成确认；若只剩 broker 2，则达不到门槛。`replica.lag.time.max.ms` 用于判定副本是否落后过久。排查时将生产回调的异常、目标分区的 ISR 变化和 follower 拉取延迟放到同一时间线上。[副本同步与 HW 源码](https://github.com/apache/kafka/blob/4.3.0/core/src/main/scala/kafka/cluster/Partition.scala) · [最小 ISR 定义](https://kafka.apache.org/43/configuration/topic-configs/) · [broker 参数](https://kafka.apache.org/43/configuration/broker-configs/)

### Q10　broker 2 刚写完就宕机。客户端超时，能判定这 20 元对应的事件丢了吗？

**从客户端看，同一个超时可能对应两种日志状态。** 如果 2 只在本机追加就故障，此前即使已按 `acks=1` 回复，只复制到 99 的合格副本接任后也可能没有 100。如果三份副本已复制、HW 已到 101，正常换主能保住 100，生产者却仍可能因成功回包丢失而超时。追加前 ISR 已不足可报 `NOT_ENOUGH_REPLICAS`，追加后才跌破门槛则可能报 `NOT_ENOUGH_REPLICAS_AFTER_APPEND`。应用保留同一个事件号，结合最终发送结果与业务记录决定是否补发。

**从服务端看，KRaft controller 选接班副本并发布元数据。** 客户端发现旧 leader 不可用或收到领导权变更错误后，刷新元数据、改连新 leader，并在交付时限内重试。遇到未完成的幂等批次，原批次身份与序列号用于识别协议重试。Kafka 4.3 还要看 ELR 特性是否启用。启用后，ISR 低于最小值时 HW 无法推进，部分已离开 ISR 的副本仍完整保有已提交历史。controller 优先从 ISR 选，ISR 为空时可选未被隔离的 ELR 副本。Kafka 4.1 起新建集群默认启用 ELR，升级集群应核对实际特性级别。强制让缺少已提交数据的落后副本接任（unclean election）则可能截掉已确认历史。[Kafka 的 ELR 与选举规则](https://kafka.apache.org/43/operations/eligible-leader-replicas/)

**最后一个追问：HW 到 101，为什么程序仍没有收到 100？** 对普通非事务记录，HW 到 101 说明 100 已达到复制提交条件。如果 P1 上从 100 开始的事务还未决，`read_committed` 消费者还受最后稳定位点 LSO 限制，它暂时读不到 100 及其后的记录；事务中止后应用也不会看到被中止的数据。即使数据已经可见，统计组仍可能停在自己的已提交位置 90。在现场分别核实**副本复制到哪、事务进展到哪、这个组提交到哪**，才能解释一笔支付的下落。[消费隔离级别](https://kafka.apache.org/43/configuration/consumer-configs/)

<a id="consumer"></a>

## 四、消费者怎样取到消息，broker 怎样记住进度

假设统计组 `stats` 要把订单 `order-17` 的支付事件 `pay-735` 计入日报。它在 `payments/P1` 的 offset 是 100。消费者会跟两种角色通信：找**分区 leader** 取记录，找**组协调器**加入组、获得分区分配、存取进度。两个角色可以恰好在同一台 broker，也可以在不同机器。入账成功与否则要看业务数据库。

<a id="pull-push"></a>

### Q11　Java 消费者订阅后，谁把 P1 分给它？数据是推过来的还是拉回来的？

**客户端先说自己关心什么。** 统计程序在配置中设置 `group.id=stats`，再订阅主题。启动时订阅一次，随后在处理循环里反复调用 `poll`。下面摘出这两个 API 调用。一个组可以订阅多个主题，同组成员分担订阅到的分区。审计程序若也要独立读取支付记录，就用自己的 `group.id=audit` 订阅 `payments`。

```java
consumer.subscribe(List.of("payments"));
ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(500));
```

**组协调器管理归属，分区 leader 提供数据。** 客户端加入组并取得分配后，假设 P1 归统计实例 A。普通消费组稳定时，组内只有 A 负责 P1。A 从组的有效位点 100 开始，向 P1 的读取节点（默认是 leader）发 `Fetch`。broker 找到相应的可见批次并返回。客户端可以先缓存，再通过一次或多次 `poll` 交给应用。审计组的进度独立，统计组读过 100，审计组仍可读取保留期内的 100。[KafkaConsumer 的订阅、拉取和分配](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

**为什么消费用 Pull？** 假设日报库变慢，消费者可以降低取数速度，把未读数据留在 broker；使用 Push 的服务端则要借助预取上限或在途额度照顾慢实例。Push 在连接和额度就绪时能随到随发。Pull 的难点是空闲时的请求成本，Kafka 用长轮询解决：例如 Fetch 要凑 64 KiB、最多等 50 ms，8 ms 凑够就可以回，超时仍不足也可以返回现有数据。这里两项配置是 `fetch.min.bytes` 和 `fetch.max.wait.ms`。`max.poll.records` 只限制一次交给业务多少条。若业务线程不断拉取再无上限地提交给线程池，压力仍会转移到客户端内存。[Fetch 的设计](https://kafka.apache.org/43/design/design/) · [消费者配置](https://kafka.apache.org/43/configuration/consumer-configs/)

### Q12　读到 offset 100、处理完 100、提交 101，各是谁知道的？重启后从哪里读？

假设 P1 末端的下一位置为 104，本例没有事务、清理空洞或新写入，客户端关闭自动提交。一次 `poll` 返回 100、101、102，三方看到的状态依次变化。

| 时刻 | 客户端下次读 | 日报库 | 协调器保存的下一位置 | 按已提交位置计算的组 lag |
|---|---:|---|---:|---:|
| 这次拉取之前 | 100 | 这三笔均未入账 | 100 | 4 |
| `poll` 返回三条 | 103 | 应用还没处理 | 100 | 4 |
| 只完成 100 的入账，尚未提交位点 | 103 | `pay-735` 已入账 | 100 | 4 |
| 应用显式提交 P1 的 101 并收到成功 | 103 | `pay-735` 已入账 | 101 | 3 |

**请求怎么走？** 客户端通过 `FindCoordinator` 找到 `stats` 的协调器，向它发 `OffsetCommit`，内容是“`stats / payments / P1` 下次从 101 开始”。组 ID 决定它对应的 `__consumer_offsets` 分区，该内部分区的 leader 所在 broker 担任协调器。协调器校验提交，把进度写入内部日志，满足复制条件后响应。换协调器时，客户端重新发现地址，新协调器从内部日志恢复进度，可通过 `OffsetFetch` 返回 101。[位点保存与故障恢复](https://kafka.apache.org/43/implementation/distribution/)

**如果第三行宕机呢？** 接手者仍从 100 读起，可能给 `pay-735` 做第二次入账。第四行宕机才从 101 恢复。已有有效提交位点时优先用它；新组没有保存值，或旧值已过期越界，才按 `auto.offset.reset` 选择位置或报错。由此也能解释为什么 CLI 的 lag 可以连续几秒不动，而程序日志里已经打印了消息。

<a id="rebalance"></a>

### Q13　P1 从实例 A 交给 B 时，谁分配、谁接手？为什么心跳还在也可能触发 rebalance？

成员加入、退出、失联，或订阅与分区数发生变化，都可能让组重新分工。P1 的消息留在原分区日志里。需要交接的是**这个组内谁有权继续消费和提交**。先看客户端配置的 `group.protocol`。

| 普通组协议 | 客户端做什么 | 协调器所在 broker 做什么 |
|---|---|---|
| `classic` | 成员 `JoinGroup`。被选为组 leader 的**消费者**依据订阅和策略计算分配，经 `SyncGroup` 提交。 | 协调成员加入、确定组 leader 并返回分配。eager 策略交接前会撤销原分配，合作式策略可保留无须移动的分区。 |
| `consumer`（Kafka 4.0 起正式可用） | 成员经 `ConsumerGroupHeartbeat` 报告订阅及当前分配，按响应逐步撤销和接管分区。 | 协调器在服务端计算目标分配。正常交接时等 A 释放 P1，再交给 B。无关分区可以继续处理。 |

**把协议放回那笔支付。** A 已把 100、101 入库。如果 A 正常收到撤销通知，停止派发并成功提交连续完成后的 102，B 就从 102 接手。如果 A 突然宕机，协调器只记着 100，B 就重读两条。协调器可以拒绝过期成员的提交；数据库仍可能收到 A 早先发出的请求，所以两次入账还要靠业务幂等防住。[消费组协议与迁移](https://kafka.apache.org/43/operations/consumer-rebalance-protocol/)

**怎样排查频繁交接？** 先把部署、心跳超时、两次 `poll` 的实际间隔、分区撤销与获得时间排在一起。会话超时检测失联，`max.poll.interval.ms` 检测应用还能否持续轮询。一次处理耗时 8 分钟、轮询上限 5 分钟，即使后台仍能发心跳，应用也已经超时。短暂重启频繁时，可以为每个实例设置组内唯一且稳定的 `group.instance.id`；静态成员轮询超时后会停止心跳，分区通常等会话超时才被重新分配。这能减少短暂离线引起的交接，也会延后真正宕机时的接管。[成员身份与超时参数](https://kafka.apache.org/43/configuration/consumer-configs/)

### Q14　同分区并行处理 100、101、102，101 失败了，组最多能提交到几？

**最多提交 101**，假设 100 及之前全部成功。客户端知道工作线程完成了 100 和 102，协调器只接收每个“组、主题、分区”的一个恢复位置。如果提交 103，新成员会从 103 开始，跳过失败的 101。如果提交 101，重启后可以补做 101，同时可能再次执行已成功的 102。

实现时让工作线程回传成功的分区与 offset，由持有 `KafkaConsumer` 的消费线程维护每个分区的完成情况。原生消费者实例不支持并发使用。下例在关闭自动提交、只确认 100 已连续完成时执行；如果直接用无参 `commitSync()`，可能提交到这次轮询已交付的 103。

```java
TopicPartition p1 = new TopicPartition("payments", 1);
consumer.commitSync(Map.of(p1, new OffsetAndMetadata(101L)));
```

等 101 也成功，才可以越过已完成的 102 提交 103。若 101 是付款、102 是同一订单的退款，退款提前执行还会破坏业务顺序；此时要按订单或分区串行执行，或用状态版本约束更新。连续提交只解决宕机后从哪里补做。[KafkaConsumer 的手动提交与并行处理](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

### Q15　只有一个分区，也想让两台机器分头干活。Share Group 改变了哪一层？

**客户端的确认单位变了。** 普通 `KafkaConsumer` 同组按分区分工。使用 `KafkaShareConsumer` 时，同组的 A、B 可从 P1 领到不同记录。假设 A 慢在 100，B 已完成 101，B 可以单独确认 101。显式确认模式下，程序按处理结果标记记录，随后可成批提交。确认可以随下一次 `ShareFetch` 发给 broker，也可以单独发 `ShareAcknowledge`，逐条区分状态的开销来自锁和状态更新，不必为每条都做一次网络往返。Kafka 从 4.2 起将 Share Groups 列为生产可用。[Share 请求协议](https://kafka.apache.org/43/design/protocol/) · [Kafka 4.2 发布说明](https://kafka.apache.org/blog/2026/02/17/apache-kafka-4.2.0-release-announcement/)

**broker 多记了一层状态。** 领出的记录有时限锁。100 被 A 持有时其他成员不能同时领取；若 A 在确认前退出，锁过期后 100 可再投。只记一个“下一位置 102”会漏掉尚未完成的 100，因此 broker 得区分哪些记录已领取、已确认或可重投。维护锁、处理确认和重投都有成本，但多条确认可以合并发送。短小且均匀的日志任务可能为此损失吞吐；同一分区里长短不一的独立任务反而可能因并行而提速。面试时可以用相同负载比较**业务成功数/秒、锁过期重投率与 P99 完成时间**。PaiSmart 当前采用普通消费组，一份文档内部的执行顺序由监听器的 Java 调用决定。[KafkaShareConsumer 的锁与确认](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaShareConsumer.html) · PaiSmart 文档任务监听器（PaiSmart 工程中的 `src/main/java/com/yizhaoqi/smartpai/consumer/FileProcessingConsumer.java`）

<a id="delivery"></a>

## 五、交付语义：顺着故障发生的瞬间判断会丢还是会重复

面试官说“丢了一条”，先问他**在哪儿少了一条**：生产端没留下待发事件、分区日志缺少一条已确认记录、消费组跳过一条、日报漏记一笔，恢复方法都不同。排查时用同一组标识贯穿三处日志，例如 `pay-735 / payments / P1 / 100 / stats`。发送成功前通常只有业务事件号，拿到 broker 回执后再补上 Kafka 坐标。

<a id="loss"></a>

### Q16　支付成功，日报少了 20 元。沿哪几个故障窗口排查？

| 宕机发生在哪两步之间 | 客户端或业务侧能看到什么 | broker 可能处于什么状态 | 怎样恢复或预防 |
|---|---|---|---|
| MySQL 支付已提交 → 创建发送任务 | 有支付记录，找不到待发事件 | 根本没有收到对应的 Produce | 订单与 outbox 事件同事务落库，由投递器补发，见 Q18 |
| 调用 `send` → 得到最终发送结果 | 只保留了“准备发送”的日志，或回调超时 | 批次可能还在客户端，也可能已追加而回复丢失 | 检查 Future/回调和事务提交结果。对协议重试开幂等；业务补发沿用同一事件号 |
| leader 以 `acks=1` 回复 → follower 复制 | 生产者拿到过成功回调和 offset | 原 leader 在复制前故障，新 leader 可能缺少日志尾部 | 跨故障域放副本，配合 `acks=all`、最小 ISR 和安全选主，见 Q09–10 |
| 消费者提交 101 → 将 100 的金额入账 | 位点提交成功，随后写库失败或工作线程退出 | 协调器记着 101；原记录 100 可能完好 | 业务成功后提交连续完成的位点，回放时做业务幂等 |
| 消费组长期停机 → 旧日志段被清理 | 恢复时组仍想从 100 读取 | 如果 P1 最早可读已是 150，100–149 已无法从该分区补回 | 按最长停机时间加追赶时间设计保留时长与容量，超出窗口从归档或源业务记录重建 |

**面试官补充：“我拿到了 P1/100，对应的 Kafka 事务也成功提交。”** 这两条证据把范围一下缩小了。接着查 100 是否仍在保留范围、`stats` 的已提交位置、消费日志里的 `pay-735`、死信与日报流水。新组从 `latest` 起步可能跳过仍保留的历史；`read_committed` 会等待前方未决事务，并过滤已中止事务；转入死信则会留下另一条记录。每种情况都能解释“日报没动”，其中只有部分情况需要补发。[Kafka 交付语义](https://kafka.apache.org/43/design/design/) · [消费者隔离级别及位点重置](https://kafka.apache.org/43/configuration/consumer-configs/)

<a id="duplicates"></a>

### Q17　生产者已经开了幂等，为什么同一笔支付还会入账两次？

先拿两条业务日志比五个字段：`eventId`、topic、partition、offset 和 `group.id`。**同一事件的两个 Kafka 坐标**，与**同一坐标被同一组执行两遍**，查的是两条不同的路径。

| 两次入账留下的证据 | 客户端发生了什么 | Kafka 为什么允许 | 处理方式 |
|---|---|---|---|
| `pay-735` 在 P1/100 和 P1/108 各有一条 | 应用调用了两次 `send`，或 outbox 已发成功却没来得及标记 | 幂等生产者的两次新调用会得到新序列号。leader 按协议识别同批重试，无法从正文猜出两笔是否为同一支付 | 让补发沿用事件号，消费端用唯一约束拦截第二次入账 |
| 同组两次处理 P1/100 | 第一次已入账，进程在提交 101 前退出 | 协调器仍保留 100，新实例从 100 恢复 | 先在数据库事务中幂等入账，再提交 Kafka 位点 |
| 换成员后两个实例都留下成功日志 | 旧实例已发出的外部调用在交接后才完成，新实例又从 100 开始 | 协调器可以拒绝失去资格的旧成员提交，无法撤回它已发给支付接口的请求 | 交接时停止派发新任务，外部调用复用幂等键或按请求号查询结果 |
| 监听重试、人工回退位点或死信回放 | 第一次执行已产生部分业务结果，重试又经过同一逻辑 | 可能重读原坐标，也可能以新坐标重投 | 记录原事件号、原坐标以及重试来源，以业务事件号统一去重 |

两个**不同组**分别读取 P1/100 属于独立订阅；若它们都能更新同一个入账表，两个程序仍要遵守同一业务唯一性约束。

**怎样只加一次 20 元？** 给处理流水建 `(业务动作, eventId)` 唯一约束。在同一个 MySQL 事务里先尝试登记 `入账 / pay-735`，只有新登记成功才更新日报，任何一步失败就回滚。提交成功后再推进消费位点。两个实例即使同时到达，数据库也只允许一个首次登记。如果只“先查一下再加钱”，两个实例可能同时查到不存在；如果先独立提交去重标记再加钱，宕机后又会漏账。外部模型或支付 API 若在超时前已经执行，需用下游幂等键、结果查询或对账来恢复。[KafkaConsumer 的消费位点与外部结果](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

### Q18　“恰好一次”到底保证哪一次？MySQL 和 Kafka 双写时怎么做？

**先问结果写在哪里。** 只谈 Kafka 输入和 Kafka 输出时，事务协调器可以处理两者；落在 MySQL 或外部服务里的结果，需要相应系统参加一致性设计。先提交位点再处理，宕机可能漏做一次，符合至多一次的思路；先处理再提交，宕机可能重做，符合至少一次的思路。

| 真实工作流 | 应用客户端怎样安排先后 | 服务端分别确认了什么 |
|---|---|---|
| 消费 `payments`，生成另一条 Kafka 汇总记录 | 禁用输入消费者自动提交。开启生产者事务，写输出，用 `sendOffsetsToTransaction` 加入消费组的下一位置 101，再提交事务 | 同一 Kafka 集群内，事务协调器协调输出记录与组位点共同提交或中止。中止时 `read_committed` 下游看不到这批输出，这次位点更新也不生效；事务跨分区并不要求一次 `poll` 读齐所有记录 |
| 已在 MySQL 完成支付，需要向 Kafka 发事件 | 在**同一数据库事务**写订单与 outbox，提交后让投递器或 CDC 发布 `pay-735`。采用轮询投递器时，等待所需 Kafka 确认后再标记已发 | MySQL 确认“有可靠的待发记录”，Kafka 确认“已接受本次投递”。若第二步成功而标记前宕机，恢复时可能再发一次，Q17 的幂等入账负责收尾 |

**为什么不能只给 Java 方法加个事务就承诺全链路恰好一次？** 假设数据库先提交，生产者还没来得及发请求就断电，Kafka 连事件内容都没见过。若反过来先提交 Kafka，再回滚数据库，下游又可能看到一笔不存在的支付。事务发件箱让重启后有东西可补，代价是允许多次投递。面试时要具体说出“哪两个结果由同一方原子提交”，以及跨出这个范围后怎样重放。[Kafka 事务设计](https://kafka.apache.org/43/design/design/) · [生产者事务 API](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html)

<a id="reliability"></a>

### Q19　要求坏一台 broker 还能继续接支付，怎样配置、验收并说明代价？

我的承诺会带前提：**起始三份副本同步、跨独立故障域、控制器多数派可用**。在这个前提下，单节点故障后，已全确认的记录应当保留；leader 切换和客户端刷新元数据期间可能短暂失败，剩两份同步副本后可以继续全确认写入。部署与验收分成以下几项。

| 谁负责 | 具体选择 | 用什么故障验证 |
|---|---|---|
| 生产者客户端 | `acks=all`、开启幂等、可重试错误在交付时间预算内重试，在途请求取兼容值；最终失败有持久待发记录承接 | 丢一次响应，检查重试原批后分区只追加一次。再模拟应用重新投递，看业务去重是否生效 |
| broker 与控制器 | 业务主题三副本，`min.insync.replicas=2`，按 `broker.rack` 及真实拓扑分开故障域，采用安全选主。同时为组位点和事务状态等内部主题规划副本与可用性 | 在三份同步时停一台，查新 leader、ISR、写入恢复时间、历史记录。再使 ISR 只剩一份，验证全确认写入会失败且告警触发 |
| 消费客户端与业务库 | 业务结果持久化后提交，采用稳定事件号去重，以支付流水对账。保留窗口覆盖停机和追赶，并保留独立灾备 | 在入账成功、提交 101 之前杀掉消费实例，核对同一事件重读后日报仍只增加 20 元 |

跨域复制的网络延迟会进入写入 P99。为了提高可用性把最小 ISR 降到 1，会改变原有的容灾承诺。误删、整集群丢失或历史过期还需要独立备份和恢复演练。线上可跟踪 `UnderMinIsrPartitionCount`、离线分区、ISR 缩小、发送失败率和最老未处理事件的年龄。[副本分布与运维](https://kafka.apache.org/43/operations/basic-kafka-operations/) · [Kafka 监控指标](https://kafka.apache.org/43/operations/monitoring/)

<a id="operations"></a>

## 六、线上排障：用两端的观测值解释同一个现象

<a id="backlog"></a>

### Q20　统计组积压十万条，第一条命令敲什么？怎么定位到底哪端慢？

先用消费组工具按分区取两次快照，再把它们和**业务成功量**放在同一时间轴上。以下命令用于查看 `stats` 组的进度、成员分配和组状态，命令输出与数值均按示例环境推演。

```bash
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group stats
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group stats --members --verbose
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group stats --state
```

| 采样时刻 | 分区 | 组已提交位置 CURRENT-OFFSET | 日志末端 LOG-END-OFFSET | LAG |
|---|---|---:|---:|---:|
| 10:00 | P1 | 100,000 | 110,000 | 10,000 |
| 10:01 | P1 | 106,000 | 122,000 | 16,000 |

60 秒里写入位置推进 12,000，约 200 个位置/秒；组提交位置推进 6,000，约 100 个位置/秒。两者相减，**lag 每秒还在净增 100**。当记录大小、事务或压缩清理造成的空洞不同，这个位点差无法直接换算为剩余工时。尤其在 PaiSmart，一份百页 PDF 和一份便签在 Kafka 中都可能只占一条任务记录。

| 观察到的现象 | 到客户端和业务查什么 | 到 broker 和协调器查什么 | 怎样决定下一步 |
|---|---|---|---|
| 所有分区 lag 同时涨 | 对比生产成功率、消费业务成功量、处理 P99、数据库限流和线程池 | 对比各分区末端的增速、Produce/Fetch 请求延迟、broker 请求排队与磁盘网络 | 写入突然翻倍而处理率稳定，按容量追赶。若写入平稳而数据库耗时大涨，先修下游 |
| 只有 P1 的 lag 涨 | 查负责 P1 的实例、key 分布、是否卡在同一 offset 重试 | 比较 P1 与其他分区的写入增速及所在 broker 的负载 | 写得明显多，查热 key；写入相近但不推进，查坏记录或慢实例 |
| 组 lag 高，客户端却快读到末端 | 对比基于读取位置的 `records-lag-max`、业务完成量、待执行队列和提交延迟 | 协调器保存的提交位置是否停住？该组是否正在换成员？ | 拉得快、做得慢，就限制在途工作。业务已完成而提交失败，再修提交链路 |
| 每逢发布就突然停止推进 | 对齐部署时间、`poll` 间隔、分区撤销/接手日志 | 观察组状态、成员数及同一分区何时重新分配 | 若交接后立即恢复，按 Q13 治理频繁再均衡；若一直慢，再查处理能力 |

**如果怀疑卡在 broker 内部呢？** 在客户端确认发送或拉取延迟上升后，可按 Produce、FetchConsumer 查看 broker 的 `RequestQueueTimeMs`、`LocalTimeMs` 和 `TotalTimeMs`。队列等待长先查请求处理线程和资源是否饱和；全确认 Produce 的 `RemoteTimeMs` 拉长时，把它与 ISR 缩小和 follower 延迟一起看。若 broker 请求耗时稳定、业务处理 P99 却上升，数据库或模型调用更值得优先排查。[请求分阶段指标](https://kafka.apache.org/43/operations/monitoring/)

**多久能追平？** 假设十万条工作量接近，修复后能持续完成 1,000 条/秒，新流量仍有 800 条/秒，净消化 200 条/秒，约需 **500 秒，即 8 分 20 秒**。只恢复到 800 条/秒，积压会停止增长却难以消退。还要检查最老任务能否等到处理完成，尤其要把追赶时间算进保留窗口。[消费组命令](https://kafka.apache.org/43/operations/basic-kafka-operations/) · [客户端与 broker 监控](https://kafka.apache.org/43/operations/monitoring/)

### Q21　该加消费者、扩分区，还是处理热 key？

**先算两端上限。** 假设峰值 2,400 条/秒，实测相同消息大小、压缩、复制和 ACK 配置下，broker 的单分区持续写入能力是 1,000 条/秒；一个消费实例顺序入账只能做 400 条/秒。写端向上取整需要 3 个分区，消费端要 6 个分区与 6 个有效成员。选择 6 个刚好覆盖该峰值，还要为故障和追赶留余量。实测容量取决于磁盘、网卡、broker 布局以及数据库承受的并发。

| 决策 | 客户端发生什么变化 | 集群上会发生什么 |
|---|---|---|
| 6 分区、3 个统计实例，加到 6 个 | 在分配均衡、下游有余量时，可由每实例负责两分区变为每实例负责一分区 | 组协调器重新分工，旧数据仍在原分区；同一分区仍由组内一个成员负责 |
| 6 分区、6 个实例，继续加到 12 个 | 对只订阅该主题的普通组，至少六个实例拿不到分区 | 增加空闲成员并没有增加分区日志或分区内消费并行度 |
| 有个大客户占一半流量，把分区数翻倍 | 按客户 ID 路由时，同一个 key 的新写入仍集中；分区数变化还可能改变它映射到哪个分区 | 既有积压留在旧分区。加 broker 后，还要合理分布 leader 和副本才能用上新增磁盘与网络 |

若业务只要求同订单有序，可以评估从客户 ID 改为订单 ID，并为切换期间同一业务键的前后顺序设计迁移方案。若整个客户的事件都必须串行，拆 key 会改变语义，应先提高单条处理能力或让业务显式处理版本和顺序依赖。[分区与副本运维](https://kafka.apache.org/43/operations/basic-kafka-operations/) · [分区选择](https://kafka.apache.org/43/configuration/producer-configs/)

### Q22　P1/100 是坏消息，怎样让后续业务继续，又能查明第 100 条去了哪里？

普通消费者读到 `pay-735` 后，如果反序列化或入账失败，broker 无法替应用判断是数据库临时过载还是消息格式真的有错。**消费侧**先区分错误：短暂超时用有限重试与退避；确定不兼容的格式，原样重复执行通常不会自愈。失败记录要保留事件号、原主题、分区、offset、异常及重试次数。

**再看两次写操作。** 恢复程序先向死信主题发一条记录，收到所需确认后，才推进原组的位点。只要是两个独立操作，死信已写、位点未提交时宕机，恢复后就可能有两份死信；反过来先提交位点，再写死信失败，则原消费路径跳过了这笔支付。纯 Kafka 场景可将死信记录及输入位点放入同一事务。若需外部人工处置，应用还要记录补偿完成的结果。

**追问：若 100 是付款，101 是退款，能先跳过付款吗？** 日志顺序始终是 100、101，但放行退款、事后回放付款会颠倒业务执行顺序。严格有序时可以暂停受影响分区，或按订单隔离并暂存后续事件，补齐付款后再恢复。能容忍独立任务完成次序时，才适合直接转死信并继续。PaiSmart 的本地重试次数和死信分区见 Q25。[Kafka 事务与消费语义](https://kafka.apache.org/43/design/design/)

### Q23　生产者一直超时，broker 进程明明活着，为什么？

“超时”描述了客户端在预算内没有得到结果。先分清等待发生在 `send` 调用内、后台 Produce 发出后，还是整个事务提交时，再去相应的服务端取证。

| 客户端表现 | 去哪台服务端看什么 | 如何缩小范围 |
|---|---|---|
| 第一次 `send` 卡住，报元数据不可用 | 是否存在主题和 leader？元数据返回的 `advertised.listeners` 地址能否从**生产者所在网络**解析和连通？权限是否足够？ | 能连接入口 broker 还要能连 P1 的 leader。正确做法是从同一网络检查返回的地址 |
| 等本地缓冲空间到 `max.block.ms` | 看 leader 的 Produce 延迟、请求队列、限流及磁盘，判断 Sender 为何长时间发不出去 | 同时检查客户端缓冲池、重试和回调耗时。扩内存可吸收短峰，长期写不动还会再次塞满 |
| 请求已发，重试后达到 `delivery.timeout.ms` | 查 P1 的 leader 是否切换、ISR 是否低于门槛、请求有无追加后失败 | `request.timeout.ms` 是单次请求的等待预算，`delivery.timeout.ms` 覆盖一条记录从入队到报告结果的总预算。若结果未知，按 Q06、Q17 的方法重试与去重 |
| 单条有回调，事务提交失败或被 fenced | 除分区 leader 外，还要看事务协调器、事务状态主题，以及是否有活跃实例复用了同一 `transactional.id` | 分别保存单次发送与整个事务的结果。客户端回调给出坐标时，事务可能仍未决定 |

回答“怎么修”之前给出一对吻合的证据，例如“客户端 14:05 报副本不足，同时 P1 的 ISR 由两份降为一份”，比单说“把超时调大”更能解释根因。[生产者超时与幂等配置](https://kafka.apache.org/43/configuration/producer-configs/) · [broker 监控](https://kafka.apache.org/43/operations/monitoring/)

<a id="project"></a>

## 七、回到 PaiSmart：用真实的 Java 调用检验前面的回答

### Q24　上传成功意味着什么？解析、分片、向量化的顺序是谁保证的？

**上传接口是生产侧。** 文件合并后，接口尝试估算向量化用量，保存文件状态，构造 `FileProcessingTask`，再执行下面的 Kafka 事务。代码调用 `send(topic, value)`，所以 record 的 key 为空，`fileMd5` 是 value 里的字段。文件本体在对象存储中，消息带的是文件地址、MD5、用户及权限信息和任务类型。UploadController（PaiSmart 工程中的 `src/main/java/com/yizhaoqi/smartpai/controller/UploadController.java`） · FileProcessingTask（PaiSmart 工程中的 `src/main/java/com/yizhaoqi/smartpai/model/FileProcessingTask.java`）

```java
kafkaTemplate.executeInTransaction(kt -> {
    kt.send(kafkaConfig.getFileProcessingTopic(), task);
    return true;
});
```

**broker 能确认的是整份任务。** 正常路径上，`executeInTransaction` 成功结束后，接口返回“文件合并成功，任务已发送到 Kafka”。分区日志里有一条文档处理任务，Kafka 能跟踪它的分区、offset 和事务结果。此时 HTTP 请求可以结束，用户无须等模型调用和 ES 写入。Kafka 提供的价值是集中上传时可以积压、按组追赶、保留窗口内回放；分区数和下游能力决定能同时做多少工作。

**监听器是消费侧。** 普通组 `file-processing-group` 订阅 `file-processing-topic1`。对于上传任务，监听器下载文件后，在一次方法调用中依次执行下面三步。第一步抛异常时会进入异常处理，这次不会执行第二步；第二步失败后如果整条任务重投，监听器会再次经过第一步。这里文档内部的依赖由 Java 调用顺序保证，Kafka 调度的工作单位是整份任务。FileProcessingConsumer.processTask（PaiSmart 工程中的 `src/main/java/com/yizhaoqi/smartpai/consumer/FileProcessingConsumer.java`）

```java
parseService.parseAndSave(task.getFileMd5(), fileStream,
        task.getUserId(), task.getOrgTag(), task.isPublic());

VectorizationService.VectorizationUsageResult vectorizationResult = vectorizationService.vectorizeWithUsage(
        task.getFileMd5(), task.getUserId(), task.getOrgTag(), task.isPublic(), task.getUserId());

documentService.markVectorizationCompleted(task.getFileMd5(), vectorizationResult);
```

**追问：加第二个消费者就能同时跑两份文件吗？** 本地业务主题默认一个分区、一个副本，组内只有一个实例能分到这个分区。要并行处理独立文件，需要分区与有效消费者的数量匹配，并确认模型、库和 ES 能承受。若今后要求同一文档多个事件固定进同一分区，还需显式传入能区分租户及文档范围的稳定 key。主题和组配置（PaiSmart 工程中的 `src/main/resources/application.yml`） · 主题创建代码（PaiSmart 工程中的 `src/main/java/com/yizhaoqi/smartpai/config/KafkaConfig.java`）

### Q25　项目有 Kafka 事务、生产重试和死信，分别在哪一端生效？

| 代码或配置 | 哪一端执行、对端负责什么 | 项目实际得到的保证 |
|---|---|---|
| `acks=all`、`enable.idempotence=true`、`retries=3` | 生产者决定确认级别和协议重试，leader 按分区的生产者序列校验、按 ISR 确认 | 可重试发送错误最多重试 3 次，仍受交付期限限制。当前 Compose 单 broker、业务主题默认单副本，成功 ACK 只有一份数据可依赖 |
| `executeInTransaction` | 上传接口的生产者提交 Kafka 事务，服务端的事务协调器负责 Kafka 事务结果 | 代码先保存 MySQL 状态，再发 Kafka 事务。若在两步之间退出，文件可以显示处理中却没有对应任务。事务发件箱是 Q18 的改进方案 |
| `DefaultErrorHandler`、`FixedBackOff(3000L, 4)` | Spring 监听容器处理可重试的业务异常，首次之后最多额外重试 4 次。达到上限后，恢复器按配置向死信主题对应分区投递 | 连同首次最多执行 5 次，两次重试相隔 3 秒。broker 存死信记录与输入组进度；需要在运行时核实转存是否成功。ES 写入与输入 offset 在现有代码中分别完成 |

**还能怎样追问？** 即使生产者使用事务，消费端也要看自己的隔离级别。项目自建 `ConsumerFactory` 的参数表没有显式设置 `isolation.level=read_committed`，因此仅凭生产端开启事务，无法声称监听器只会看到已提交事务。面试中说出实际配置，比笼统承诺“保证不丢不重”更准确。生产、消费工厂和错误处理器（PaiSmart 工程中的 `src/main/java/com/yizhaoqi/smartpai/config/KafkaConfig.java`） · 单节点部署（PaiSmart 工程中的 `docs/docker-compose.yaml`） · [隔离级别](https://kafka.apache.org/43/configuration/consumer-configs/)

### Q26　lag 已经是零，但用户搜不到文档；重放又怕重复计费。你怎么查？

1. **从上传侧取证。** 按用户和文件 MD5 找合并请求与 `executeInTransaction` 结果，核对发送的主题、文件地址和权限。若 MySQL 已经显示处理中，发送是否成功仍需单独确认。
2. **从 broker 侧划定范围。** 确认查看的是正确集群、`file-processing-topic1` 和 `file-processing-group`，对照各分区末端与已提交位置，并查 `file-processing-dlt`。lag 为零能说明组位点追到了观察到的末端。它不能告诉你某份文件是否产生过有效分片。
3. **回到消费者和业务结果。** 用同一文件查监听器接收、重试、文件状态、实际分片数及 ES 索引，再核对文档可见权限。源码里有一个具体分支：`vectorizeWithUsage` 取不到分片时会返回用量 0、分片数 0，随后调用方仍会执行完成状态更新。所以“已完成、lag 为零、搜不到”这三个现象可以同时成立。监听器与状态更新（PaiSmart 工程中的 `src/main/java/com/yizhaoqi/smartpai/consumer/FileProcessingConsumer.java`） · 向量化与零分片分支（PaiSmart 工程中的 `src/main/java/com/yizhaoqi/smartpai/service/VectorizationService.java`）
4. **判断是否适合重放。** 如果模型请求已执行、ES 写入成功，程序却在提交位点前退出，同一任务可能再次调用模型并写 ES。当前索引文档使用随机 UUID。可改用含租户、文档版本和分片标识的稳定 ID 来控制重复索引；对于有计费的模型调用，还要记录请求号、复用供应商支持的幂等键，或查询调用结果。稳定的 ES ID 本身无法替用户核对第二次计费。

**把这道题当作整篇的口试。** 面试官给一个“成功”或“超时”，先指出是哪个客户端、哪个请求、哪台服务端；再说双方此刻各掌握哪份状态；最后指出用哪条业务记录验证结果。放回这个项目，发送事务回答“任务发出了吗”，组位点回答“重启从哪儿读”，分片和索引回答“用户现在能搜到什么”。
