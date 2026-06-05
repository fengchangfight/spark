# Spark 源码阅读知识沉淀


## 一、High-Level Architecture（顶层架构总览）

### 1.1 整体架构分层

Apache Spark 是一个**统一的分析引擎**，其架构层次如下：

```
                        用户层 (API Layer)
        ┌─────────────────────────────────────────────────┐
        │  RDD API  │  DataFrame/Dataset API  │  SQL API  │
        │  (低级)    │  (中级, 类型安全 + 无类型)  │  (声明式)  │
        └──────────────┬──────────────────────────────────┘
                       │
                    SparkSession (统一入口)
                       │
        ┌──────────────▼──────────────────────────────────┐
        │            Catalyst 优化器框架 (SQL 引擎核心)       │
        │  Parser → Analyzer → Optimizer → Planner         │
        │  SQL文本 → 未解析逻辑计划 → 已解析逻辑计划 →        │
        │  优化逻辑计划 → 物理计划                            │
        └──────────────┬──────────────────────────────────┘
                       │
        ┌──────────────▼──────────────────────────────────┐
        │           Spark Core (分布式执行引擎)              │
        │  SparkContext → DAGScheduler → TaskScheduler     │
        │  (Stage划分)  (Task调度)  (集群资源管理)            │
        └──────────────┬──────────────────────────────────┘
                       │
        ┌──────────────▼──────────────────────────────────┐
        │         集群资源管理层 (Resource Managers)         │
        │  Standalone │ YARN │ Kubernetes │ Mesos │ Local  │
        └──────────────┬──────────────────────────────────┘
                       │
        ┌──────────────▼──────────────────────────────────┐
        │          存储层 (Storage Layer)                   │
        │  HDFS / S3 / GCS / 本地文件系统 / 各类数据源        │
        └─────────────────────────────────────────────────┘
```

### 1.2 模块依赖关系（自底向上）

- **common/** (基础工具层): unsafe (堆外内存), network-common/shuffle (Netty网络), utils (工具类), kvstore (KV存储), sketch (概率数据结构)
- **core/** (核心执行引擎): rdd (RDD抽象), scheduler (DAGScheduler+TaskScheduler), shuffle (插件化Shuffle), storage (BlockManager), memory (统一内存管理), executor (Executor进程), deploy (Standalone部署), rpc (Netty RPC), serializer (序列化), broadcast (广播变量), metrics (指标)
- **sql/** (Spark SQL引擎): catalyst (查询优化器核心, 含parser/analysis/optimizer/plans/expressions/trees/rules/types/encoders), core (执行引擎, 含execution/classic/internal/streaming), hive (Hive集成), connect (gRPC分离架构)
- **streaming/** (DStream, 旧版), **mllib/** (机器学习), **graphx/** (图计算)
- **resource-managers/** (YARN/K8s), **connector/** (Kafka/Avro)
- **python/** (PySpark), **R/** (SparkR)

### 1.3 关键入口对象速查

| 全局对象 | 获取方式 | 包含的核心服务 |
|----------|----------|---------------|
| `SparkContext` | 用户创建 | DAGScheduler, TaskScheduler, SparkEnv |
| `SparkEnv` | `SparkEnv.get` | RpcEnv, BlockManager, MemoryManager, ShuffleManager, SerializerManager |
| `SparkSession` | `SparkSession.builder().getOrCreate()` | SQL入口, 持有 SessionState |
| `SessionState` | `sparkSession.sessionState` | Analyzer, Optimizer, Planner, CatalogManager, FunctionRegistry |
| `SharedState` | `sparkSession.sharedState` | 跨 Session 共享的状态 (Hive client, ExternalCatalog) |

---

## 二、Spark Core 设计思想

### 2.1 核心抽象：RDD（Resilient Distributed Dataset）

**文件路径**: `core/src/main/scala/org/apache/spark/rdd/RDD.scala`

RDD 是 Spark 最基础的抽象，代表一个**不可变、分区的、可并行操作的元素集合**。通过五个核心属性定义：

| 属性 | 方法 | 含义 |
|------|------|------|
| 分区列表 | `getPartitions: Array[Partition]` | 数据被划分为哪些分片 |
| 计算函数 | `compute(Partition, TaskContext): Iterator[T]` | 如何对每个分区进行计算 |
| 依赖列表 | `getDependencies: Seq[Dependency[_]]` | 父 RDD 的依赖关系 |
| 分区器 | `partitioner: Option[Partitioner]` | 仅对 KV 型 RDD |
| 优先位置 | `getPreferredLocations(Partition): Seq[String]` | 数据本地性偏好 |

**精妙之处**：

- **惰性求值（Lazy Evaluation）**：所有 transformation 只构建 DAG，不执行。只有 action 触发 job。允许全局优化。
- **血统（Lineage）**：每个 RDD 记录父 RDD 的依赖。分区丢失通过 lineage 重算——"Resilient"核心。
- **窄依赖 vs 宽依赖**：窄依赖可 pipeline 在同一 stage；宽依赖(Shuffle)划分 stage 边界。
- **模板方法模式**：调度框架仅依赖五个抽象方法，不依赖具体实现。

### 2.2 执行流程：SparkContext → Job → Stage → Task

```
SparkContext.runJob(rdd, func)
    ▼
DAGScheduler.handleJobSubmitted()
    ├─ 从 action RDD 沿 lineage 向前遍历
    ├─ 遇到 ShuffleDependency 划分 Stage 边界
    └─ 生成 ResultStage + 若干 ShuffleMapStage，按序提交
    ▼
DAGScheduler.submitMissingTasks(stage)
    ├─ Stage 包装为 TaskSet
    └─ 确定 preferredLocations，提交给 TaskScheduler
    ▼
TaskScheduler.submitTasks(taskSet)
    ├─ TaskSetManager 管理生命周期
    └─ SchedulerBackend 分发 Task 到 Executor
    ▼
Executor.run() → Task.run() → RDD.compute()
```

**关键类**：

| 类 | 文件路径 | 职责 |
|----|----------|------|
| `SparkContext` | `core/.../SparkContext.scala` | 用户入口 |
| `DAGScheduler` | `core/.../scheduler/DAGScheduler.scala` | Stage 级调度 |
| `TaskScheduler` (trait) | `core/.../scheduler/TaskScheduler.scala` | Task 调度接口 |
| `TaskSchedulerImpl` | `core/.../scheduler/TaskSchedulerImpl.scala` | 默认实现 |
| `TaskSetManager` | `core/.../scheduler/TaskSetManager.scala` | 延迟调度、推测执行 |
| `SchedulerBackend` | `core/.../scheduler/SchedulerBackend.scala` | 集群管理器接口 |
| `Task` | `core/.../scheduler/Task.scala` | ResultTask/ShuffleMapTask |

### 2.3 SparkEnv：运行时环境容器

**文件路径**: `core/src/main/scala/org/apache/spark/SparkEnv.scala`

全局运行时环境（`SparkEnv.get`），Driver 和每个 Executor 各一个：

```
SparkEnv
  ├── RpcEnv            — Netty RPC 通信环境
  ├── SerializerManager — 序列化管理器
  ├── MapOutputTracker  — Shuffle 输出跟踪
  ├── BroadcastManager  — 广播变量管理
  ├── BlockManager      — 存储核心
  ├── MemoryManager     — 内存管理
  ├── ShuffleManager    — Shuffle (插件化)
  └── MetricsSystem     — 指标收集
```
---

## 三、Spark SQL / Catalyst 设计思想

### 3.1 Catalyst 优化器 —— 完整的编译器架构

```
SQL Query
    │
    ▼
┌─────────────────────────────┐
│  Parser (ANTLR)              │  → Unresolved Logical Plan
│  文件: catalyst/parser/      │
└─────────────┬───────────────┘
              ▼
┌─────────────────────────────┐
│  Analyzer (语义分析, 70+规则)  │  → Resolved Logical Plan
│  文件: catalyst/analysis/    │
└─────────────┬───────────────┘
              ▼
┌─────────────────────────────┐
│  Optimizer (逻辑优化, 40+规则) │  → Optimized Logical Plan
│  文件: catalyst/optimizer/   │
└─────────────┬───────────────┘
              ▼
┌─────────────────────────────┐
│  Planner (物理计划生成)        │  → Physical Plan (SparkPlan)
│  文件: execution/SparkStrategies.scala │
└─────────────┬───────────────┘
              ▼
┌─────────────────────────────┐
│  物理层面优化                  │
│  WholeStageCodegen / AQE     │
└─────────────┬───────────────┘
              ▼
         RDD[InternalRow]
```

### 3.2 TreeNode 树形框架 —— Catalyst 的骨架

**类层次结构**：

```
TreeNode[BaseType]  (抽象基类, extends Product)
    │
    ├── Expression     — 表达式树
    │   ├── LeafExpression / Unary / Binary / Ternary
    │   ├── NamedExpression (Alias, Attribute...)
    │   └── AggregateFunction (Sum, Count, Avg...)
    │
    └── QueryPlan[PlanType] — 查询计划树
        ├── LogicalPlan  (Project, Filter, Join, Aggregate...)
        └── SparkPlan    (ProjectExec, FilterExec, HashJoin...)
```

TreeNode 核心能力（文件: `catalyst/trees/TreeNode.scala`）：
- `transformDown` / `transformUp` — 树变换
- `transformWithPruning` — 带 BitSet 剪枝的高效变换
- `foreach` / `collect` / `find` — 遍历收集
- `makeCopy` — 基于反射的零代码增量复制（Scala case class + 反射）
- `fastEquals` / `semanticHash` — 语义等价比较
- `treeString` — 树结构打印（调试利器）

**精妙——TreePattern 剪枝**：每个 TreeNode 声明 `nodePatterns: BitSet`，transform 规则先检查 BitSet 是否有匹配模式（如 JOIN）再进入子树，大幅减少无效遍历。

### 3.3 RuleExecutor —— 规则执行引擎

文件: `catalyst/rules/RuleExecutor.scala`

将规则组织为批次（Batch），在计划树上迭代应用直到定点（fixpoint）：
- `Strategy.FixedPoint(maxIterations)` — 重复应用直到计划不再变化
- `Strategy.Once` — 仅应用一次
- `QueryPlanningTracker` — 记录每个规则的耗时和执行次数
- `PlanChangeLogger` — side-by-side diff 可视化计划变化

### 3.4 Expression 系统（300+ 表达式）

文件: `catalyst/expressions/Expression.scala`

覆盖数学、字符串、日期时间、聚合函数、窗口函数、条件、JSON/XML/CSV、谓词、哈希等。

关键抽象层次：
- `Nondeterministic` — 非确定性 (rand, uuid)
- `Unevaluable` — 不可求值的占位符
- `CodegenFallback` — 回退解释执行
- `TimeZoneAwareExpression` — 时区感知

**双模式执行**：每个表达式同时支持 Interpreted（`eval`）和 Codegen（`doGenCode`）。


### 3.5 WholeStageCodegen（全阶段代码生成）

文件: `sql/core/.../execution/WholeStageCodegenExec.scala`

**杀手级性能优化**：将多算子物理计划融合为单个 Java 函数，手写 for 循环直接生成字节码，消除虚调用和中间物化。

```
传统火山模型:            WholeStageCodegen:
算子A.next()             while (hasNext) {
  ↓                      // 算子A逻辑内联
算子B.next()              // 算子B逻辑内联
  ↓                      // 算子C逻辑内联
算子C.next()             }
```

### 3.6 Adaptive Query Execution (AQE)

文件: `sql/core/.../execution/adaptive/`

运行时根据中间数据统计动态调整执行计划：
- 动态合并 Shuffle 分区
- 动态切换 Join 策略（SortMergeJoin → BroadcastHashJoin）
- 动态优化倾斜 Join
- 动态分区裁剪

### 3.7 QueryExecution —— SQL 执行工作流

文件: `sql/core/.../execution/QueryExecution.scala`

持有 SparkSession + LogicalPlan + 各阶段 lazy val:
- `analyzed` → `withCachedData` → `optimizedPlan` → `sparkPlan` → `executedPlan`
- 每个阶段通过 RuleExecutor 在计划树上应用规则批次


---

## 四、内存管理与存储层

### 4.1 UnifiedMemoryManager（统一内存管理）

**文件路径**: `core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala`

```
JVM Heap
├── Reserved Memory (300MB 保留)
└── Usable Memory (spark.memory.fraction, 默认 0.6)
    ├── Storage Memory (默认 50%) — 缓存 RDD/DataFrame
    └── Execution Memory (默认 50%) — shuffle/join/sort/aggregation
```

**精妙——动态借还机制**：
- Storage 可借 Execution 空闲内存缓存数据
- Execution 可借 Storage 空闲内存，且**不能**被 Storage 驱逐（驱逐计算数据太复杂）
- Execution 回收时淘汰借出的缓存块

类层次：`MemoryManager (abstract)` → `UnifiedMemoryManager`（唯一实现）

### 4.2 BlockManager（存储核心）

**文件路径**: `core/src/main/scala/org/apache/spark/storage/BlockManager.scala`

每个 Executor 一个 BlockManager：
```
BlockManager
  ├── MemoryStore          — 内存存储 (基于 MemoryManager)
  ├── DiskStore            — 磁盘存储
  ├── BlockTransferService — 远程数据传输 (Netty)
  ├── BlockManagerMaster   — 与 Driver 通信，上报/查询块位置
  └── ShuffleClient        — 读取 Shuffle 数据
```

---

## 五、Shuffle 框架（插件化设计）

**ShuffleManager trait**: `core/.../shuffle/ShuffleManager.scala`

三个核心方法：`registerShuffle` / `getWriter` / `getReader`

默认实现 `SortShuffleManager` 内部三种 Writer 自动选择：
1. **BypassMergeSortShuffleWriter** — 无聚合+少分区 → 每分区单独文件
2. **SerializedShuffleWriter** — 无聚合+多分区 → 序列化排序+索引
3. **UnsafeShuffleWriter** — 有聚合 → 堆外排序+溢出

---

## 六、关键设计模式总结

| 设计模式 | 应用 | 体现 |
|----------|------|------|
| 模板方法 | RDD | `compute/getPartitions` 由子类实现 |
| 策略模式 | 物理计划 | `SparkStrategy` 匹配逻辑→物理 |
| 责任链 | 规则执行 | RuleExecutor 按批次顺序应用规则 |
| 访问者 | 树遍历 | TreeNode.foreach/collect/map |
| 装饰器 | 缓存 | CheckpointRDD/BlockRDD 包装原始 RDD |
| 观察者 | 事件总线 | LiveListenerBus → SparkListener |
| 插件化 | Shuffle/数据源 | ShuffleManager/DataSourceV2 |
| 惰性求值 | RDD变换 | 构建 DAG，action 触发执行 |

---

## 七、精妙设计盘点

1. **RDD 五属性抽象**：极简却完备，所有优化建立在此之上
2. **Lineage + Checkpoint 双重容错**：日常靠 lineage 重算，长链靠 checkpoint 截断
3. **Catalyst Tree + Rule 范式**：不可变树+模式匹配+规则，极富声明性
4. **WholeStageCodegen**：火山模型→手写 for 循环，消除虚调用
5. **UnifiedMemoryManager 动态借还**：Execution/Storage 共享内存池
6. **惰性求值 + DAG 全局优化**：跨变换优化，减少 shuffle
7. **AQE 运行时自适应**：打破一次优化永不回头
8. **TreePattern 剪枝**：BitSet 快速判断，减少无效遍历
9. **Shuffle 三档自动选择**：根据条件自动选最优策略
10. **Plugin 容器机制**：SparkContext/SparkSession 关键点注入自定义逻辑

---

*最后更新：2026-06-05*
---

## 八、Shuffle 框架、Stage 划分与 Job 触发机制（详细源码分析）

> 本章深入剖析四个理论重度相关的核心机制：
> 1. Transformation 如何构建 DAG，Action 如何触发 Job
> 2. 窄依赖 vs 宽依赖（ShuffleDependency）的源码级区别
> 3. DAGScheduler 如何划分 Stage（最关键的责任链）
> 4. Shuffle 框架的完整读写链路

### 8.1 Transformation vs Action：惰性求值的实现

**核心思想**：Transformation 是**声明式的**——只构建 RDD 血缘图不计算；Action 是**命令式的**——触发实际计算。

**源码证据**（`core/.../rdd/RDD.scala`）：

- `map()` (L424) 只创建 `new MapPartitionsRDD`，不计算。
- `collect()` (L1072) 调用 `sc.runJob(this, ...)`，阻塞等待结果。
- `foreach()` (L1053) 同样调用 `sc.runJob()`。

MapPartitionsRDD 使用 `RDD(oneParent)` 构造器（`OneToOneDependency`），因此 map/filter 等 transformation 永远不产生 shuffle。

### 8.2 窄依赖 vs 宽依赖（ShuffleDependency）

**类层次**（`core/.../Dependency.scala`）：

```
Dependency[T] (abstract, Serializable)
  ├── NarrowDependency[T]          — 窄依赖：pipeline 在同一 stage 内
  │   ├── OneToOneDependency       — 1:1 映射 (map, filter)
  │   └── RangeDependency          — 区间映射 (union)
  │
  └── ShuffleDependency[K,V,C]     — 宽依赖：需要 shuffle，划分 stage 边界
      (直接继承 Dependency，不是 NarrowDependency)
```

**ShuffleDependency 核心字段**：partitioner（分区器）、serializer（序列化器）、keyOrdering（排序）、aggregator（聚合器）、mapSideCombine（map端预聚合）。

**关键**：构造函数中立即调用 `shuffleManager.registerShuffle(shuffleId, this)`，在 Driver 端注册 shuffle。

**ShuffleDependency 何时产生**——以 `combineByKeyWithClassTag` 为例：

```
if (self.partitioner == Some(partitioner)) {
  // 已有相同分区器 → mapPartitions → 窄依赖！无 shuffle！
} else {
  new ShuffledRDD[K,V,C](self, partitioner)  // → ShuffleDependency → 宽依赖
}
```

当父 RDD 已按相同 partitioner 分区时，不做 shuffle（shuffle 避免优化）。

### 8.3 Action → Job 的完整触发链路

```
RDD.collect() / RDD.foreach() / RDD.count() / ...
    ↓
SparkContext.runJob(rdd, func, partitions, ...)
    ↓
DAGScheduler.runJob()
    ↓
DAGScheduler.submitJob()
    ├── eagerlyComputePartitionsForRddAndAncestors(rdd)  // 提前触发 getPartitions
    ├── new JobWaiter(jobId, partitions.size, resultHandler)  // 等待 Promise
    └── eventProcessLoop.post(JobSubmitted(...))  // 投递事件（解耦合）
            ↓
DAGScheduler.handleJobSubmitted()
```

### 8.4 Stage 划分算法（核心）

**handleJobSubmitted()** 入口：

1. `createResultStage(finalRDD, func, partitions, jobId)` → 创建 ResultStage
2. `getShuffleDependenciesAndResourceProfiles(rdd)` → **核心：遍历依赖链收集 shuffle 边界**
3. `getOrCreateParentStages(shuffleDeps)` → 为每个 shuffle 依赖创建 ShuffleMapStage
4. `submitStage(finalStage)` → 递归提交

**getShuffleDependenciesAndResourceProfiles()** 是 Stage 划分的核心算法：

```
traverseRDDGraph(rdd):
  遍历每个 RDD 的 dependencies:
    - 遇到 NarrowDependency: 继续向前遍历（合并到同一 stage）
    - 遇到 ShuffleDependency: 收集该依赖，停止向前！
```

这保证了：Stage 内部只有窄依赖的 pipeline，Stage 之间通过 Shuffle 连接。

**getOrCreateShuffleMapStage()** 的逻辑：
- `shuffleIdToMapStage` Map 中查找 → 如果已存在直接复用（多个 Job 共享同一 shuffle 数据）
- 不存在 → 递归创建该 shuffle 依赖的所有祖先 stage → 最后创建当前 stage

**submitStage()** 的递归逻辑：
```
if 有未完成的父 stage:
    for parent in missing_parents:
        submitStage(parent)    // 先提交父 stage
    waitingStages += this      // 当前 stage 等待
else:
    submitMissingTasks(this)   // 父全部完成，创建 Task
```

### 8.5 Task 的两种类型

**submitMissingTasks()** 中创建 Task：

```
stage match {
  case ShuffleMapStage → new ShuffleMapTask(id, ..., taskBinary, partition, ...)
  case ResultStage    → new ResultTask(id, ..., taskBinary, partition, ..., outputId, ...)
}
```

两种 Task 的核心区别在 `runTask()`:

**ResultTask.runTask()**: 反序列化 `(RDD, func)` → `func(context, rdd.iterator(partition, context))` — 执行用户 action 函数

**ShuffleMapTask.runTask()**: 反序列化 `(RDD, ShuffleDependency)` → `dep.shuffleWriterProcessor.write(rdd.iterator(...), dep, ...)` — 计算 RDD 然后写入 Shuffle

### 8.6 Shuffle 读写链路

**写端**:
```
ShuffleMapTask.runTask()
  → ShuffleWriteProcessor.write(records, dep, ...)
    → ShuffleManager.getWriter(handle, mapId, ...)
      → SortShuffleManager 三选一:
         BypassMergeSortShuffleWriter | SerializedShuffleWriter | UnsafeShuffleWriter
  → 返回 MapStatus → Driver 存入 MapOutputTrackerMaster
```

**读端**:
```
ShuffledRDD.compute(partition, context)
  → MapOutputTracker.getMapSizesByExecutorId(shuffleId, ...)
  → ShuffleManager.getReader(handle, ...)
    → BlockStoreShuffleReader.read()
      → ShuffleBlockFetcherIterator 拉取数据
      → 反序列化 + 排序/聚合
```

### 8.7 完整链路图解

以 `rdd.map(_+1).filter(_>0).groupByKey().count()` 为例：

```
Transformation 阶段（构建 DAG，不执行）:
  rdd → map(...) → MapPartitionsRDD(OneToOne)      [窄依赖]
      → filter(...) → MapPartitionsRDD(OneToOne)    [窄依赖]
      → groupByKey() → ShuffledRDD(ShuffleDependency) [宽依赖！]
      → count() → ACTION!

Stage 划分结果:
  Stage 0 (ShuffleMapStage): rdd → map → filter → [Shuffle Write]
  Stage 1 (ResultStage):     [Shuffle Read] → count

执行顺序:
  submitStage(Stage1) → 发现缺少 Stage0 → submitStage(Stage0)
    → Stage0 Task 全部成功 → Stage1 就绪
    → Stage1 Task 执行 count → 结果返回 Driver → Job 结束
```

### 8.8 设计精要

| # | 要点 | 说明 |
|---|------|------|
| 1 | **Stage 划分算法** | `getShuffleDependenciesAndResourceProfiles()` 遍历依赖链：窄依赖继续，宽依赖收集并停止 |
| 2 | **ShuffleMapStage 复用** | `shuffleIdToMapStage` 缓存，同一 shuffle 被多个 Job 使用时不会重复计算 |
| 3 | **事件驱动架构** | `submitJob` 通过 `eventProcessLoop.post()` 投递事件，保证单线程状态变更 |
| 4 | **Task 闭包差异** | ShuffleMapTask 携带 `(RDD, ShuffleDependency)`，ResultTask 携带 `(RDD, func)` |
| 5 | **窄依赖 pipeline** | 同一 stage 内通过迭代器链式传递（`iter => iter.map(f).filter(g)`），内存高效 |
| 6 | **ShuffleManager 插件化** | ShuffleDependency 构造时调用 `shuffleManager.registerShuffle()`，全权委托 |
---

## 九、数据倾斜（Data Skew）调优实战

> 数据倾斜是 Spark 作业中的头号性能杀手。根因在于 ShuffleDependency 的 Partitioner 将相同 key 的数据路由到同一 partition，当某 key 数据量远超其他 key 时，负责该 partition 的 Task 成为瓶颈。

### 9.1 如何识别数据倾斜

| 检查方法 | 具体操作 | 判断标准 |
|----------|----------|----------|
| Spark UI Stage 详情 | 看 Shuffle Read/Write 分布 | 某 Task 数据量为其他的 3-5 倍+ |
| Task Duration 分布 | 看 Median vs Max | Median 远小于 Max |
| GC Time | 慢 Task 的 GC 指标 | 异常高，堆内存不够频繁 GC |
| Spill 量 | Shuffle Spill | 倾斜 Task 大量 spill 到磁盘 |

典型症状：99% Task 在 1 分钟内完成，但有 1-2 个 Task 跑了 30+ 分钟。

### 9.2 调优决策树

```
数据倾斜 → 发生在哪个算子？
│
├─ 聚合类 (groupByKey/reduceByKey/aggregateByKey)
│   ├─ reduceByKey 替代 groupByKey → map-side combine
│   └─ 两阶段聚合 (加盐局部聚合 + 去盐全局聚合)
│
├─ Join 类
│   ├─ 有小表 → Broadcast Hash Join
│   ├─ 大表+大表 + 倾斜key已知且少 → 分离热点key单独join
│   ├─ 大表+大表 + 倾斜未知/大量 → Salting (加盐打散)
│   └─ Spark 3.0+ → AQE 自动倾斜优化 (首选!)
│
└─ 通用手段
    ├─ 增加 shuffle 并行度
    ├─ 过滤异常 key (业务允许时)
    └─ 开启 AQE
```

### 9.3 Salting（加盐打散）— 最通用的方法

**原理**：在倾斜 key 上附加随机后缀（0~N-1），打散到多个 partition，局部聚合后再去盐合并。

**Scala 实现**：
```scala
// 原始：rdd.reduceByKey(_ + _)
// Salting:
rdd.map{case(k,v) => ((k, Random.nextInt(200)), v)}
   .reduceByKey(_ + _)          // 局部聚合
   .map{case((k,_),v) => (k,v)}
   .reduceByKey(_ + _)          // 全局聚合
```

**Spark SQL 实现**：
```sql
WITH salted AS (
  SELECT CONCAT(key, '_', CAST(FLOOR(RAND()*200) AS STRING)) AS k, SUM(value) AS v
  FROM t GROUP BY CONCAT(key, '_', CAST(FLOOR(RAND()*200) AS STRING))
)
SELECT SUBSTRING_INDEX(k, '_', 1) AS key, SUM(v) AS total
FROM salted GROUP BY SUBSTRING_INDEX(k, '_', 1)
```

**工业实践**：盐数 100~500；先采样找出 Top-N 热点 key 精准加盐；仅适用于 SUM/COUNT/MAX/MIN（结合律+交换律）。

### 9.4 Broadcast Hash Join — 小表 Join 的最优解

**原理**：小表通过 BroadcastManager 发送到每个 Executor 内存。大表无需 shuffle，直接 map 端 hash lookup join。完全消除 shuffle。

```scala
spark.sql("SELECT /*+ BROADCAST(small) */ * FROM big JOIN small ON ...")
bigDF.join(broadcast(smallDF), "key")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "104857600")  // 100MB
```

**工业阈值**：默认 10MB 太保守；Executor 内存充足设 50-100MB；>4GB 可设 200MB。

### 9.5 分离热点 key 单独 Join

热点 key 单独 broadcast lookup join（无 shuffle），普通 key 正常 join，最后 union。

### 9.6 AQE 自动倾斜优化（Spark 3.0+ 首选）

```scala
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")
```

**机制**：Stage 完成后 AQE 检测倾斜 partition → 拆分为多个子 partition → 另一侧复制多份 → 自动等效 Salt Join，无需改代码。仅对 SortMergeJoin 有效。

### 9.7 Map-Side Combine

`reduceByKey` 在 map 端先局部聚合（`mapSideCombine=true`），极大减少 shuffle 数据量。源码层面：`ShuffleDependency` 携带 aggregator，`SortShuffleManager` 选择 `UnsafeShuffleWriter` 在 shuffle 写前先聚合。

```
groupByKey: [K1,V1],[K1,V2],[K1,V3] → Shuffle → [K1,[V1,V2,V3]]
reduceByKey: [K1,V1],[K1,V2],[K1,V3] → map聚合 → [K1,Vsum] → Shuffle
```

### 9.8 工业调优检查清单

| 优先级 | 检查项 | 操作 |
|--------|--------|------|
| P0 | 确认是倾斜 | Spark UI 看 Max vs Median Task Duration |
| P0 | 开启 AQE | `spark.sql.adaptive.enabled=true` |
| P1 | 能否 Broadcast Join | 有小表？调大 autoBroadcastJoinThreshold |
| P1 | reduceByKey 替代 groupByKey | 聚合函数支持时始终用 reduceByKey |
| P2 | 热点 key 已知且少 | 分离热点 key + broadcast lookup join |
| P2 | 倾斜广泛存在 | Salting 两阶段聚合/Join |
| P3 | 增加并行度 | spark.sql.shuffle.partitions 适当放大 |
| P3 | 过滤异常 key | 业务允许时去掉 null/异常数据 |

## 十、OOM（Out of Memory）问题调优实战

> Spark OOM 的根因在于 JVM 内存不足。第四章已铺垫了 `UnifiedMemoryManager` 的内存分区模型，OOM 排查的本质就是**定位哪个内存区域出了问题，然后针对性调整**。

### 10.1 JVM 内存全景回顾

```
JVM Heap（spark.executor.memory）
│
├── Reserved Memory (300MB, 硬编码)
│
├── Spark Memory Pool（spark.memory.fraction, 默认 0.6）
│   ├── Storage Memory（spark.memory.storageFraction, 默认 0.5）
│   │   └── 用途: RDD/DataFrame cache, broadcast 变量
│   └── Execution Memory（剩余部分）
│       └── 用途: shuffle/join/sort/aggregation 的中间缓冲
│
├── User Memory（1 - spark.memory.fraction, 默认 0.4）
│   └── 用途: 用户数据结构（UDF 内部对象、mapPartitions 中的对象）
│       └── **这里没有 Spark 托管的 spill 机制!**
│
└── Off-Heap Memory（spark.memory.offHeap.enabled=true 时启用）
    └── 用途: Tungsten 页式堆外内存

YARN/K8s Container = spark.executor.memory + spark.executor.memoryOverhead
                   （memoryOverhead 默认 = max(384MB, 10% × executor.memory)）
```

### 10.2 OOM 类型分类速查

| OOM 类型 | 典型日志特征 | 根因 | 占比 |
|----------|-------------|------|------|
| **Driver OOM** | `OutOfMemoryError` on Driver | collect() 数据太大、broadcast 过大 | 15% |
| **Execution OOM** | `OutOfMemoryError` + 堆栈含 `ShuffleExternalSorter` | Shuffle 数据超 Execution Memory | 25% |
| **Storage OOM** | `OutOfMemoryError` + 堆栈含 `MemoryStore` | cache/persist 过多 | 10% |
| **User Memory OOM** | `OutOfMemoryError` + 无 Spark 堆栈特征 | UDF/mapPartitions 内对象撑爆 | 20% |
| **GC Overhead OOM** | `GC overhead limit exceeded` | JVM 花 >98% 时间 GC 却回收 <2% 内存 | 15% |
| **Direct Buffer OOM** | `Direct buffer memory` | 堆外内存/Netty 连接过多 | 10% |
| **YARN Container OOM** | `Container killed by YARN` | 堆+堆外总量超 container 限制 | 5% |

### 10.3 调优决策树

```
OOM → 看日志 + Spark UI
│
├─ Driver OOM?
│   ├─ collect() → take(N)/toLocalIterator/直接写文件
│   ├─ Broadcast 过大 → 减小表 / 不用 broadcast
│   └─ 大量 Accumulator → 减少 / 自定义聚合替代
│
├─ Execution OOM? (Shuffle/Join 阶段)
│   ├─ 单 Task 数据量过大 → 增加 spark.sql.shuffle.partitions
│   ├─ 数据倾斜 → 见第九章
│   ├─ spill 仍不够 → 增加 executor memory 或调 storageFraction
│   └─ 减少 spark.memory.storageFraction（给 Execution 让路）
│
├─ Storage OOM? (Cache 相关)
│   ├─ 不必要缓存 → unpersist() 释放
│   ├─ 缓存策略优化 → MEMORY_AND_DISK 替代 MEMORY_ONLY
│   └─ 减少 spark.memory.storageFraction
│
├─ User Memory OOM? (代码层面)
│   ├─ mapPartitions 一次性加载太多 → 用 map 替代或分批处理
│   ├─ UDF 内部对象太大 → 优化算法
│   └─ 增加 spark.executor.memory
│
├─ GC Overhead OOM?
│   ├─ 减少缓存数据 → 释放不必要的 cache
│   ├─ 增加内存 → executor memory
│   └─ 换 GC 算法 → G1GC: -XX:+UseG1GC
│
└─ Direct Buffer / YARN OOM?
    ├─ 增加 spark.executor.memoryOverhead
    └─ 减少并发连接 → spark.shuffle.io.numConnectionsPerPeer
```

### 10.4 核心调优技巧

#### 技巧 1：增加 Shuffle 分区数

**原理**：分区越多，每个 Task 处理的数据越少，所需 Execution Memory 越小。

```scala
// 默认 200 在生产太小，按数据量调整
spark.conf.set("spark.sql.shuffle.partitions", "2000")
// 指导值: 单个 partition = 128MB~256MB
```

**注意**：过多导致大量小文件。一般 guide 是单个 partition 128MB~256MB。

---

#### 技巧 2：按场景调整 Memory Fraction

| 场景 | storageFraction | 原因 |
|------|:---:|------|
| **Execution 密集型**（大量 shuffle/join，少 cache） | **0.3** | 多给 Execution，少给 Storage |
| **Storage 密集型**（大量 cache/persist） | **0.7** | 多给缓存空间 |
| 通用默认 | **0.5** | 均衡分配 |

**经验之谈**：大多数 OOM 是 Execution Memory 不足导致。默认 Execution 只有 `0.6×0.5=30%` Heap。生产环境普遍设 `storageFraction=0.3`（Execution 有 42% Heap）。

---

#### 技巧 3：Kryo 序列化

Java 原生序列化内存开销大，Kryo 可大幅降低：

```scala
spark.conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
```

---

#### 技巧 4：优化 Cache 策略

```scala
// 用完释放:
df.unpersist()

// 序列化缓存省内存:
df.persist(StorageLevel.MEMORY_AND_DISK_SER)

// 只缓存被多次读取的中间结果——只读一次的 cache 是纯浪费
```

---

#### 技巧 5：mapPartitions 内分批处理

```scala
// ❌ 危险: 整个分区加载到内存
df.mapPartitions { iter => val all = iter.toList; process(all) }

// ✅ 安全: 分批流式处理
df.mapPartitions { iter => iter.grouped(1000).flatMap(process) }
```

---

#### 技巧 6：GC 调优

```bash
# G1GC（推荐，executor memory > 8GB）
-XX:+UseG1GC -XX:InitiatingHeapOccupancyPercent=35

# Parallel（批处理，吞吐优先）
-XX:+UseParallelGC -XX:+UseParallelOldGC -XX:NewRatio=4
```

| | G1GC | Parallel |
|--|------|----------|
| 场景 | 大内存(>8GB)、低延迟 | 纯批处理、吞吐优先 |
| GC 暂停 | 可控 | 大堆可能长暂停 |

---

#### 技巧 7：增加 memoryOverhead

**问题**：YARN/K8s 限制的是 堆+堆外 总量，memoryOverhead 默认只有 `max(384MB, 10% executor memory)`，堆外包括 Netty Buffer + Code Cache + Metaspace + Thread Stacks。

```scala
spark.conf.set("spark.executor.memoryOverhead", "2g")   // 按需放大
```

**触发信号**：日志中有 `Container killed by YARN` / `Direct buffer memory` OOM。

---

#### 技巧 8：避免 Driver OOM

| 场景 | 方案 |
|------|------|
| `collect()` 数据太大 | `take(N)` / `toLocalIterator` / 直接写成文件 |
| Broadcast 表太大 | 调小 `autoBroadcastJoinThreshold`，确认是否真需 broadcast |
| `show()` 太多行 | 限制行数，避免 `show(false)` 截断长字符串 |

### 10.5 OOM 排查 SOP

```
Step 1: 确认 OOM 类型
  → grep "OutOfMemoryError" executor logs
  → Spark UI Executors → GC Time / Memory 使用趋势
  → 定位 Driver vs Executor、哪个 Stage

Step 2: 检查数据量
  → Shuffle Write/Read 总量是否远超预期？
  → 是否有数据倾斜（个别 Task 数据量远大于其他）？

Step 3: 检查内存配置
  → executor.memory / memoryOverhead 是否合理？
  → spark.memory.fraction / storageFraction 是否适合作业类型？
  → spark.sql.shuffle.partitions 是否足够？

Step 4: 一次只改一个参数
  → 先调最可能的参数
  → 对比调整前后的 Spark UI metrics

Step 5: 验证（同一数据重跑）
  → OOM 消失 → 观察是否引入新问题 → 搞定！
```

### 10.6 工业级基准配置

```scala
// Executor
spark.executor.memory = 8g
spark.executor.memoryOverhead = 2g
spark.executor.cores = 4

// 内存分配（关键！Execution 优先）
spark.memory.fraction = 0.6
spark.memory.storageFraction = 0.3  // 默认 0.5 对 Execution 不友好

// Shuffle
spark.sql.shuffle.partitions = 2000

// 序列化
spark.serializer = org.apache.spark.serializer.KryoSerializer

// AQE
spark.sql.adaptive.enabled = true
spark.sql.adaptive.coalescePartitions.enabled = true
```
## 十一、运行超时 / 长耗时问题调优实战

本章从诊断到止损，按"先分类后对症"的思路总结。

### 11.1 典型超时信号速查

| 日志 / 现象 | 关联参数 | 含义 |
|-------------|----------|------|
| `Future timed out after [X]` | `spark.network.timeout` / `spark.rpc.askTimeout` | RPC 通信超时 |
| `FetchFailed` | `spark.reducer.maxReqsInFlight` | Shuffle 拉取失败 |
| `Job aborted` | `spark.sql.broadcastTimeout` / OOM | Stage 失败 |
| Task 长期 RUNNING | 倾斜 / 慢计算 | 个别拖全局 |
| 大量 Task 排队 | Cores/Executor 不足 | 资源等待 |

### 11.2 Spark UI 诊断指标

| 指标 | 怎么看 | 判定 |
|------|--------|------|
| Task Duration 分布 | Stage → Summary | Max ≫ Median = 倾斜; 都慢 = 系统性 |
| GC Time | Task 详情 | >10% Duration = 内存不足 |
| Spill | Stage → Spill | 有 = Execution Memory 不足 |
| Scheduler Delay | Stage 指标 | 大 = 资源不足/调度瓶颈 |
| Fetch Wait Time | Stage 指标 | 长 = 网络/上游慢 |

### 11.3 决策树

```
慢 → UI → Task Duration 分布
├─ 少数慢 → 倾斜 → 第九章
├─ 全慢 + GC/Spill 高 → OOM → 第十章
├─ 全慢 + Shuffle 数据大 → 分区不够 → 技巧1
├─ Scheduler Delay 高 → 资源不足 → 技巧7
├─ Fetch 失败 → 通信超时 → 技巧5
└─ Driver 慢 → collect/show/小文件 → 技巧9
```

### 11.4 十大技巧

**1. 增加 shuffle 分区数** `spark.sql.shuffle.partitions=2000`（按 128-256MB/partition）

**2. Broadcast Join** `/*+ BROADCAST(small) */` + `autoBroadcastJoinThreshold=100MB`

**3. Kryo 序列化** `spark.serializer=org.apache.spark.serializer.KryoSerializer`

**4. AQE 分区合并** `adaptive.enabled=true` + `advisoryPartitionSizeInBytes=64MB`

**5. 超时参数**（紧急止血）`network.timeout=800s` / `rpc.askTimeout=600s`

**6. 输入文件分区** `maxPartitionBytes=256MB` / `openCostInBytes=16MB`

**7. 资源分配** `dynamicAllocation=true` / `executor.cores=4` / `memoryOverhead=2g`

**8. Cache 复用** Spark UI 同一表被 Scan 多次 → 该 cache

**9. 避免大结果集回传** 用 `write.parquet()` 替代 `collect()`

**10. Join 前预过滤** Join 前各自 filter，减少 Shuffle 数据量

### 11.5 排查 SOP

```
Step 1: 定位慢 Job/Stage → Spark UI SQL tab
Step 2: Duration 分布 → Max ≫ Median? → 倾斜 or 系统性
Step 3: 资源 → GC/Spill/Delay/Fetch Wait
Step 4: 数据量 → Input/Shuffle 是否超预期
Step 5: 一次改一个参数 → 重跑对比
Step 6: 验证改善
```

### 11.6 综合配置

```scala
spark.network.timeout = 800s
spark.rpc.askTimeout = 600s
spark.sql.shuffle.partitions = 2000
spark.serializer = org.apache.spark.serializer.KryoSerializer
spark.sql.autoBroadcastJoinThreshold = 104857600
spark.sql.adaptive.enabled = true
spark.sql.adaptive.coalescePartitions.enabled = true
spark.sql.adaptive.skewJoin.enabled = true
spark.dynamicAllocation.enabled = true
spark.executor.cores = 4
spark.executor.memory = 8g
spark.executor.memoryOverhead = 2g
spark.memory.fraction = 0.6
spark.memory.storageFraction = 0.3
```

---

## 十二、其他高频调优领域补遗

本章补齐前面三章（倾斜/OOM/超时）未覆盖但在企业实践中同样高频的调优领域。

### 12.1 小文件问题（Small Files）

**问题本质**：HDFS/S3 上每个文件都占用 NameNode 元数据（约150字节）。大量小文件导致：
- Driver端 list/read 耗时暴增（Task数 ≈ 文件数）
- NameNode RPC 压力大
- Task调度开销远超计算开销

**产生场景**：`spark.sql.shuffle.partitions` 设太大；上游数据源本身就是大量小文件；多次 repartition/coalesce 不当。

**解决方案**：

```scala
// 写端合并：减少写出分区数
df.coalesce(10).write.parquet("output")  // coalesce 无shuffle
df.repartition(10).write.parquet("output")  // repartition 有shuffle但均匀
// 读端合并：调大单分区读入量
spark.conf.set("spark.sql.files.maxPartitionBytes", "268435456")  // 256MB
spark.conf.set("spark.sql.files.openCostInBytes", "16777216")     // 16MB
// SQL中合并输出文件
INSERT OVERWRITE TABLE target SELECT * FROM source DISTRIBUTE BY 10;
// 定期合并
spark.read.parquet("path").repartition(100).write.parquet("merged")
```

**判断标准**：Task数量 >> 数据量/128MB，且每个Task数据量 < 10MB。

---

### 12.2 文件格式与I/O选型

| 场景 | 推荐格式 | 原因 |
|------|----------|------|
| 数仓ETL（写多读少） | Parquet + Snappy | 写快、体积适中 |
| 报表查询（读多写少） | ORC + Zlib | 体积最小、谓词下推好 |
| 流式写入 | Parquet | 批量快速写入 |
| 频繁传输(Schema演化) | Avro | Schema演化天然支持 |
| 原始日志存档 | Text + Gzip | 可读性、兼容性 |

```scala
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
spark.conf.set("spark.sql.parquet.filterPushdown", "true")  // 确保开启
```

---

### 12.3 UDF 性能优化

**性能层级（快→慢）**：
```
Built-in Functions > Pandas UDF (Vectorized) > Scala UDF > Python UDF
```

**优化策略**：
1. 优先用内置函数（如 `upper()` 替代自定义UDF）
2. Python UDF改为 Pandas UDF（速度提升 3-100x）
3. 多个UDF合并为一个，减少序列化往返

---

### 12.4 推测执行（Speculative Execution）

当个别Task因硬件/GC抖动异常慢时，在其他节点启动相同Task的备份副本竞争完成：

```scala
spark.conf.set("spark.speculation", "true")
spark.conf.set("spark.speculation.multiplier", "3")  // 超median ×3触发
spark.conf.set("spark.speculation.quantile", "0.75")
```

✅适合：慢Task少且根因是环境抖动；❌不适合：数据倾斜（推测同样慢）、写操作action。

---

### 12.5 Join 策略选择体系

| Join类型 | 触发条件 | Shuffle | 适用 |
|----------|----------|:---:|------|
| Broadcast Hash Join | 一侧 < 阈值 | 无 | 小表Join大表 |
| Shuffled Hash Join | 分区方式一致+一侧够小 | 有 | AQE自动选 |
| Sort Merge Join | 默认 | 有 | 大表Join大表 |
| Broadcast NL Join | 非等值Join不可避免 | 无 | 尽量避免 |

Hint语法：`/*+ BROADCAST(t1) */` / `/*+ MERGE(t1,t2) */` / `/*+ SHUFFLE_HASH(t1) */`

工业经验：能用Broadcast就不要SortMerge；SortMerge的spill阈值可调小至100000。

---

### 12.6 资源配比与动态分配

```
executor.cores = 4或5（不超5，HDFS吞吐最优）
executor.memory = (节点总内存-系统开销) / executor数 ≈ 8GB~16GB
memoryOverhead = max(384MB, 10% × executor.memory)
```

```scala
spark.dynamicAllocation.enabled = true
spark.dynamicAllocation.minExecutors = 2
spark.dynamicAllocation.maxExecutors = 200
spark.dynamicAllocation.executorIdleTimeout = 30s
spark.dynamicAllocation.cachedExecutorIdleTimeout = infinity
```

---

### 12.7 元数据与统计信息管理（CBO）

Catalyst的CBO依赖表统计做Join序排列：

```sql
ANALYZE TABLE my_table COMPUTE STATISTICS;
ANALYZE TABLE my_table COMPUTE STATISTICS FOR COLUMNS col1, col2;

SET spark.sql.cbo.enabled = true;
SET spark.sql.cbo.joinReorder.enabled = true;
```

ETL完成后立即ANALYZE；ANALYZE FOR COLUMNS只对Join key和Filter列做。

---

### 12.8 Kryo 注册深度优化

注册类后Kryo用小整数ID替代完整类名，再提升2-5x：

```scala
spark.kryo.registrationRequired = true
spark.kryo.classesToRegister = com.company.MyClass,org.apache.spark.sql.Row,...
```

---

### 12.9 Dynamic Partition Pruning (DPP)

Spark 3.0+自动将维度表过滤结果推到大表分区扫描（默认开启，确保不关）：

```scala
spark.sql.optimizer.dynamicPartitionPruning.enabled = true
```

前提：大表按Join key分区，维度表按同一key过滤。

---

### 12.10 Structured Streaming 特有调优

| 调优点 | 建议 |
|--------|------|
| Trigger间隔 | 10s~60s，平衡延迟和吞吐 |
| 状态存储 | RocksDB + 本地磁盘 |
| Watermark | 不宜过小（丢数据）也不宜过大（状态膨胀） |
| 输出模式 | Append 最快；Complete 有状态膨胀风险 |
| Kafka偏移限制 | `maxOffsetsPerTrigger` 限流 |
| MiniBatch | `foreachBatch` 合并小批次写入 |

---

### 12.11 工业调优全景图

```
Spark作业调优全景：

┌──────────────────────────────────────────────────────────┐
│ 1. 应用级: SQL写法 → filter前推/JOIN顺序/聚合简化         │
│ 2. 配置级: shuffle.partitions / AQE / 序列化              │
│ 3. 存储级: 文件格式 / 压缩 / 分区策略 / ANALYZE            │
│ 4. 资源级: executor配比 / 动态分配 / 内存比例              │
│ 5. 故障级: 倾斜 / OOM / 超时 → 见第九~十一章               │
└──────────────────────────────────────────────────────────┘

优先级（投入产出比）: 改SQL > 调参数 > 加资源 > 改格式 > 止血
```

---

## 十三、RDD / DataFrame / Partition 基础概念与逻辑到物理实现

本章系统梳理 Spark 最核心的基础抽象，以及从声明式代码到分布式执行的完整映射链路。

### 13.1 三层 API 抽象对照

```
     RDD[T]                    DataFrame = Dataset[Row]         Dataset[T]
     ──────                    ────────────────────────         ──────────
     无 schema 概念             有 schema (StructType)           有 schema + 类型安全
     编译时无类型检查           编译时无类型检查                 编译时类型检查
     T 是任意 Java/Scala 对象   Row 是通用行容器                T 是 case class / 元组
     通过闭包操作               通过 Column 表达式操作           通过 lambda / 表达式
     直接操作分区迭代器         通过 Catalyst 优化后转为 RDD    通过 Catalyst 优化后转为 RDD
```

**关系链**：

```
Dataset[T]  -- `.rdd` 属性 -->  RDD[InternalRow]  (底层都是 RDD)
DataFrame  -- is a -->  Dataset[Row]
```

源码中 Dataset 是 abstract class，持有 `queryExecution: QueryExecution` 和 `encoder: Encoder[T]`。
DataFrame 本质上就是 `Dataset[Row]`——Row 是泛型容器，通过位置或名称访问列。

### 13.2 Partition：最底层的数据切分抽象

**文件**: `core/src/main/scala/org/apache/spark/Partition.scala`

```scala
trait Partition extends Serializable {
  def index: Int            // 该分区在父 RDD 中的编号
  override def hashCode(): Int = index
}
```

极简——只要求"我是第几个分区"。不同 RDD 通过不同实现来携带额外信息：

| Partition 实现 | 所属 RDD | 携带信息 |
|---------------|----------|----------|
| `HadoopPartition` | HadoopRDD | InputSplit（HDFS 文件块信息） |
| `ShuffledRDDPartition` | ShuffledRDD | 只有 index |
| `CoalescedRDDPartition` | CoalescedRDD | parentIndices（合并了哪些父分区） |
| `ParallelCollectionPartition` | ParallelCollectionRDD | 本地集合切片 |

**关键**：`getPartitions` 返回 `Array[Partition]`，DAGScheduler 据此决定创建多少个 Task。

### 13.3 RDD：五属性抽象和具体 RDD 类型

#### 13.3.1 RDD 核心抽象

`abstract class RDD[T]` 定义五个核心方法（子类必须实现至少前三个）：

```scala
// 1. 分区列表——数据被切成了多少块
protected def getPartitions: Array[Partition]

// 2. 计算函数——如何对每个分区进行计算
def compute(split: Partition, context: TaskContext): Iterator[T]

// 3. 依赖列表——父 RDD 是什么，依赖类型是什么
protected def getDependencies: Seq[Dependency[_]]

// 4. 分区器——仅 KV 型 RDD 有，决定数据如何路由
@transient val partitioner: Option[Partitioner] = None

// 5. 优先位置——数据本地性偏好（HDFS 块位置等）
protected def getPreferredLocations(split: Partition): Seq[String] = Nil
```

**调度框架只依赖这五个抽象方法**，子类自由实现 `compute` 即可。

#### 13.3.2 关键 RDD 子类一览

| RDD 类型 | compute 逻辑 | 依赖类型 | 典型产生方式 |
|----------|-------------|----------|-------------|
| **MapPartitionsRDD** | `f(ctx, idx, parent.iterator(partition))` | OneToOneDependency | map / filter / flatMap |
| **ShuffledRDD** | 从 ShuffleReader 读取上游 map 输出 | ShuffleDependency | groupByKey / join / repartition |
| **CoalescedRDD** | 合并多个父分区到一个分区 | NarrowDependency | coalesce |
| **HadoopRDD** | 读取 HDFS InputSplit | 无（叶子 RDD） | sc.textFile / spark.read |
| **UnionRDD** | 拼接多个父 RDD 分区 | RangeDependency | union |
| **CheckpointRDD** | 从 checkpoint 文件读取 | OneToOneDependency | checkpoint |
| **CartesianRDD** | 笛卡尔积遍历 | NarrowDependency | cartesian |

**MapPartitionsRDD 源码**（`rdd/MapPartitionsRDD.scala`）：

```scala
private[spark] class MapPartitionsRDD[U, T](
    var prev: RDD[T],
    f: (TaskContext, Int, Iterator[T]) => Iterator[U],  // (ctx, partitionIndex, inputIter)
    ...) extends RDD[U](prev) {  // ← 调用 RDD(oneParent) 构造器 = OneToOneDependency

  override val partitioner = if (preservesPartitioning) firstParent[T].partitioner else None
  override def getPartitions: Array[Partition] = firstParent[T].partitions  // ← 分区数不变!
  override def compute(split: Partition, context: TaskContext): Iterator[U] =
    f(context, split.index, firstParent[T].iterator(split, context))
}
```

**关键发现**：MapPartitionsRDD 的分区数等于父 RDD 分区数，且依赖是 OneToOneDependency。所以 map/filter 不会改变分区数，也不会产生 shuffle。

### 13.4 DataFrame / Dataset 的 Logical Plan 层

Dataset 的每个 transformation 都只是构建一个 LogicalPlan 节点：

```scala
// Dataset.select() 内部实际是构建了一个 Project 逻辑计划节点
abstract class Dataset[T] {
  def queryExecution: QueryExecution    // ← 持有整个查询生命周期
  def rdd: RDD[T]                       // ← 最终落地到 RDD
  val sparkSession: SparkSession
  val encoder: Encoder[T]               // ← 类型编解码
}
```

**关键**：Dataset 内部持有一个 `QueryExecution`，它包裹了从 logical plan 到 physical plan 再到 RDD 的完整管线。

### 13.5 Logical Plan → Physical Plan 映射

```
LogicalPlan 节点              →   SparkPlan 执行算子
──────────────────────────        ──────────────────
Project (select)              →   ProjectExec
Filter (where)                →   FilterExec
Join                          →   BroadcastHashJoinExec / SortMergeJoinExec / ShuffledHashJoinExec
Aggregate (groupBy + agg)     →   HashAggregateExec / ObjectHashAggregateExec / SortAggregateExec
Sort / OrderBy                →   SortExec
LocalLimit                    →   TakeOrderedAndProjectExec 或 LimitExec
Repartition                   →   ShuffleExchangeExec
Coalesce                      →   CoalesceExec (无shuffle)
```

**SparkPlanner / SparkStrategy** 负责这段映射：

```scala
// 每个 SparkStrategy 返回一个 PartialFunction[LogicalPlan, Seq[SparkPlan]]
// 如果匹配成功则返回物理计划，否则返回 Nil
abstract class SparkStrategy extends GenericStrategy[SparkPlan] {
  // 具体实现如：JoinSelection, Aggregation, BasicOperators 等
}
```

### 13.6 完整执行链（端到端）

以 `df.select(col).filter(...).groupBy(...).agg(...).count()` 为例：

```
Phase 1: 构建 LogicalPlan（惰性，不执行）
  df.select → Project
  .filter   → Filter
  .groupBy  → Aggregate(分组表达式, 聚合函数)
  .agg      → Aggregate(附加的聚合函数)
  此时：Dataset 内部 queryExecution.logical = Unresolved LogicalPlan

Phase 2: Action 触发 (count)
  Dataset.count() → queryExecution.executedPlan.executeCollect()
                    ↓
               SparkContext.runJob(rdd, ...)

Phase 3: QueryExecution 管线（lazy val 链式推导）
  logical (Unresolved)
    → analyzed (由 Analyzer 解析表名/列名/类型)
    → optimizedPlan (由 Optimizer 应用规则)
    → sparkPlan (由 SparkPlanner 转换为物理计划)
    → executedPlan (经过 prepareForExecution 添加 AQE/Codegen)
    → RDD[InternalRow] ← 最终落地

Phase 4: RDD → DAGScheduler → Stage → Task
  RDD 被 DAGScheduler 划分为 Stage → TaskSet → Executor 上执行
```

**总结**：

```
用户代码 (SQL/DataFrame/RDD API)
        ↓
   LogicalPlan 树 (惰性构建)
        ↓
   Optimized LogicalPlan (Catalyst 优化)
        ↓
   SparkPlan 树 (物理计划)
        ↓
   RDD[InternalRow] (DAG)
        ↓
   Stage → Task → Executor 执行
```

`DataFrame = Dataset[Row] = RDD[InternalRow] 的声明式包装 + Catalyst 优化层` —— 这是 Spark SQL 最核心的架构思想。

---

## 十四、Spark UI 使用与调试技巧

> Spark UI 是生产环境中排查问题的第一入口。本章梳理每个 Tab 的解读方式和常见场景的诊断套路。

### 14.1 Spark UI 架构概览

```
默认地址: http://<driver-host>:4040
历史服务器: http://<history-server>:18080 (需配置 spark.eventLog.enabled=true)

Tab 导航:
  Jobs    → 作业级别：Job 列表、Stage DAG、Event Timeline
  Stages  → Stage 级别：Task Duration / Metrics 分布、Aggregated Metrics
  Storage → 缓存级别：RDD/DataFrame 缓存大小、StorageLevel、驱逐情况
  Environment → 配置级别：所有 Spark/Hadoop/System 属性
  Executors → Executor 级别：内存/GC/Shuffle/Task 分布
  SQL     → SQL 级别：每个 Query 的执行计划和物理指标 (仅 DataFrame/SQL 作业)
  Streaming → 流式指标：延迟、吞吐、状态 (仅 Streaming 作业)
```

### 14.2 Jobs Tab：作业全景

**关键信息**：
- Job 列表 → 每个 Action 触发一个 Job；看 Job Duration 找出最慢的
- 点击 Job → 展开 Stage DAG（以图形展示 Stage 依赖关系）
- **Event Timeline** → 看每个 Executor 的 Task 起止时间，直观看到长尾 Task

**调试技巧**：
- 如果某个 Job 有大量跳过的 Stage（灰色），说明缓存生效了
- 如果多个 Job 都在重复计算同一个 Stage → 应该加 cache

### 14.3 Stages Tab：最核心的调试 Tab

#### 14.3.1 Stage 列表页

| 列 | 含义 | 调试用途 |
|----|------|----------|
| Duration | Stage 总耗时 | 找最慢 Stage |
| Tasks: Succeeded/Total | Task 成功/总数 | 看是否有失败重试 |
| Input | 读取数据量 | 输入阶段专用 |
| Output | 写出数据量 | 结果阶段专用 |
| Shuffle Read | 从上游 shuffle 读取量 | 下游 stage 专用 |
| Shuffle Write | 写入 shuffle 数据量 | 上游 stage 专用 |

#### 14.3.2 Stage 详情页——Summary Metrics（最重要！）

| 指标 | 怎么看 |
|------|--------|
| **Duration** | Min / Median / Max — Max ≫ Median 表示倾斜 |
| **GC Time** | GC Time / Duration > 10% → 内存不足 |
| **Spill (Memory)** | > 0 → Execution Memory 不足，数据溢写到磁盘 |
| **Spill (Disk)** | > 0 → 确认溢写 |
| **Shuffle Read Size / Records** | 看是否均匀，不均匀 → 数据倾斜 |
| **Shuffle Write Size / Records** | 同上 |
| **Shuffle Read Fetch Wait Time** | 大 → 网络延迟或上游慢 |
| **Scheduler Delay** | 大 → Executor 不够或调度瓶颈 |
| **Task Deserialization Time** | 大 → 闭包/broadcast 太大 |
| **Result Serialization Time** | 大 → 结果集太大 |
| **Getting Result Time** | Driver 拉取结果耗时 |

#### 14.3.3 诊断速查

```
症状                                    → 根因 → 对应章节
─────────────────────────────────────────────────────────────
Max Duration ≫ Median + 少数慢Task      → 数据倾斜 → 第九章
全部 Task Duration 都高                  → 系统性瓶颈
GC Time 高 (>10% Duration)              → 内存不足/GC压力 → 第十章
Spill > 0                               → Execution Memory 不足 → 第十章
Scheduler Delay 高                      → Executor 不够/调度慢 → 第十一章
Shuffle Read Size 不均匀                → 上游写倾斜 → 第九章
Fetch Wait Time 高                      → 网络/上游 Map 慢 → 第十一章
Task Deserialization Time 高            → 闭包/broadcast 大
Result Serialization Time 高            → collect 结果太大
大量 Task 重试（Attempt）               → 失败重试，点进去看异常
```

### 14.4 Storage Tab：缓存诊断

| 指标 | 含义 |
|------|------|
| RDD Name | 缓存的 RDD/DataFrame 名称 |
| Storage Level | 缓存级别（MEMORY / DISK / SER 等） |
| Cached Partitions | 已缓存分区数 / 总分区数 |
| Size in Memory | 内存中的大小 |
| Size on Disk | 溢写到磁盘的大小（有值→内存不够） |

**最佳实践**：
- 如果一个 RDD 的 Size on Disk > 0，说明内存不够完整缓存，考虑换 `MEMORY_AND_DISK_SER`
- 如果缓存了不需要的数据，点 RDD Name 看到 DAG 确认后 unpersist

### 14.5 Executors Tab：资源诊断

| 指标 | 含义 |
|------|------|
| Task Time | 各 Executor 的总 Task 执行时间（是否均匀？） |
| Total Tasks | 各 Executor 执行的 Task 数（是否均匀？） |
| Shuffle Read/Write | 各 Executor 的 Shuffle 数据量 |
| Storage Memory | 缓存使用的内存量 |
| GC Time | JVM GC 时间（占比高 → 内存压力大） |

**诊断**：
- 某个 Executor 的 Task Time / Tasks 明显不均匀 → 调度倾斜或数据倾斜
- 某个 Executor 的 GC Time 异常高 → 该 Executor 内存不足或缓存过大
- 大量 Executor 的 Task Time 都低但有少数很高 → 经典倾斜

### 14.6 SQL Tab：SQL/DataFrame 专用调试

**三个层次**：
1. **Query 列表** → 每个 query 的 Duration，找最慢的 query
2. **Query 详情** → SQL 文本 + 三个 plan：
   - Logical Plan（Parsed / Analyzed / Optimized）
   - Physical Plan（含每个算子的 metrics）
   - WholeStageCodeGen（看生成了哪些代码）
3. **每个算子的 Metrics**：

| 算子指标 | 含义 |
|----------|------|
| number of output rows | 输出行数 |
| scan time | 数据源扫描耗时 |
| shuffle bytes written/read | Shuffle 数据量 |
| sort time | 排序耗时 |
| peak memory | 峰值内存使用 |
| spill size | 溢写到磁盘的数据量 |

**找瓶颈**：展开执行计划，找到 metrics 中 `spill size` 最大或 `peak memory` 最高的算子 → 通常是 shuffle 或 aggregation 算子。

### 14.7 完整调试流程

```
Step 1: Jobs Tab → 找到最慢的 Job
Step 2: 点击 Job → 看 Stage DAG → 找到最慢的 Stage
Step 3: Stage 详情 → Summary Metrics → Duration 分布
        ├─ Max ≫ Median → 数据倾斜 → 点击慢 Task 看具体指标
        └─ 均匀但都慢 → 看 GC / Spill / Scheduler Delay / Fetch Wait
Step 4: 根据指标跳转到对应章节调优
Step 5: SQL Tab → 确认逻辑计划是否合理（是否有不必要的 shuffle/扫描）
Step 6: Executors Tab → 确认资源分配是否均匀
```

### 14.8 History Server 配置

```scala
// 开启事件日志（生产必备！）
spark.eventLog.enabled = true
spark.eventLog.dir = hdfs://namenode:8020/spark-eventlog/
spark.history.fs.logDirectory = hdfs://namenode:8020/spark-eventlog/

// 保留已完成应用的 UI 数据
spark.history.ui.port = 18080
spark.history.retainedApplications = 50
```

---

## 十五、Driver 与 Executor：概念层、物理层与内存全景

本章从三个层次系统解释 Driver 和 Executor：
1. 逻辑概念层：它们是什么角色、分别做什么
2. 物理部署层：它们跑在哪里、和物理机/容器/进程的关系
3. 内存结构层：JVM 堆内存如何切分、各自用途

### 15.1 Driver：概念与职责

**一句话定义**：Driver 是 Spark Application 的"大脑"——运行 `main()` 方法的进程。

```
Driver 的五大职责：

  1. 创建 SparkContext（Spark 应用的入口）
        └── 初始化 SparkEnv / BlockManager / LiveListenerBus 等组件

  2. 将用户代码转换为 Job / Stage / Task
        └── 通过 DAGScheduler 划分 Stage，通过 TaskScheduler 提交 Task

  3. 调度 Task 到 Executor 上执行
        └── 通过 SchedulerBackend 与 Cluster Manager 交互

  4. 跟踪所有 Executor 的状态和 Task 执行进度
        └── 接收 Task 结果、处理失败重试、推测执行

  5. 在 Web UI (端口 4040) 上展示作业运行状态
        └── 从 LiveListenerBus 收集事件，渲染 Jobs/Stages/Executors/SQL 等 Tab
```

**Driver 的唯一性**：一个 Spark Application 只有一个 Driver。Driver 挂了，整个 Application 就挂了。

### 15.2 Executor：概念与职责

**一句话定义**：Executor 是 Spark Application 的"手脚"——实际执行 Task 计算的 JVM 进程。

```
Executor 的四大职责：

  1. 接收并执行 Driver 发来的 Task（反序列化 → 执行 → 返回结果）
        └── 每个 Task 对应 RDD 的一个 Partition

  2. 读写 Shuffle 数据
        └── Map 端：将数据按 Partitioner 分区写到本地磁盘
        └── Reduce 端：从其他 Executor 拉取对应分区的数据

  3. 缓存数据（RDD / DataFrame 的 cache）
        └── 通过 BlockManager 管理内存和磁盘缓存

  4. 向 Driver 汇报心跳和 Task 状态
        └── 定期发送心跳（默认 10s），报告执行进度和资源使用
```

**Executor 的多实例性**：一个 Application 可以有多个 Executor，每个 Executor 可以同时运行多个 Task（由 `spark.executor.cores` 决定）。

### 15.3 逻辑概念 → 物理部署的映射关系

这是理解 Spark 分布式架构最关键的一张图：

```
┌──────────────────────────────────────────────────────────────────────────┐
│                           Cluster (集群)                                  │
│                                                                          │
│  ┌──────────────────────────┐  ┌──────────────────────────┐              │
│  │   物理机 / 虚拟机 (Node 1)│  │   物理机 / 虚拟机 (Node 2)│  ...         │
│  │                          │  │                          │              │
│  │  ┌────────────────────┐  │  │  ┌────────────────────┐  │              │
│  │  │  YARN Container /  │  │  │  │  YARN Container /  │  │              │
│  │  │  K8s Pod           │  │  │  │  K8s Pod           │  │              │
│  │  │                    │  │  │  │                    │  │              │
│  │  │  [Executor JVM]    │  │  │  │  [Executor JVM]    │  │              │
│  │  │  cores = 4         │  │  │  │  cores = 4         │  │              │
│  │  │  memory = 8g       │  │  │  │  memory = 8g       │  │              │
│  │  │  ├─ Task 1(P0)     │  │  │  │  ├─ Task 9(P8)     │  │              │
│  │  │  ├─ Task 2(P1)     │  │  │  │  ├─ Task 10(P9)    │  │              │
│  │  │  ├─ Task 3(P2)     │  │  │  │  ├─ Task 11(P10)   │  │              │
│  │  │  └─ Task 4(P3)     │  │  │  │  └─ Task 12(P11)   │  │              │
│  │  └────────────────────┘  │  │  └────────────────────┘  │              │
│  │                          │  │                          │              │
│  │  ┌────────────────────┐  │  │                          │              │
│  │  │  [Executor JVM]    │  │  │  (可能还有更多 Executor)  │              │
│  │  │  cores = 4         │  │  │                          │              │
│  │  └────────────────────┘  │  └──────────────────────────┘              │
│  └──────────────────────────┘                                            │
│                                                                          │
│  ┌──────────────────────────────────────────────────────────┐            │
│  │              物理机 / 虚拟机 (Driver Node)                │            │
│  │  ┌────────────────────────────────────────────────────┐  │            │
│  │  │  [Driver JVM]                                       │  │            │
│  │  │  SparkContext → DAGScheduler → TaskScheduler        │  │            │
│  │  │  不执行 Task，只调度和管理                            │  │            │
│  │  └────────────────────────────────────────────────────┘  │            │
│  └──────────────────────────────────────────────────────────┘            │
└──────────────────────────────────────────────────────────────────────────┘
```

**映射关系总结**：

| 概念层 | 物理层 | 说明 |
|--------|--------|------|
| **Driver** | 1 个 JVM 进程 | 运行在集群中的某台机器上（client 模式在提交机器，cluster 模式由 Cluster Manager 分配） |
| **Executor** | N 个 JVM 进程 | 每个运行在一个 YARN Container / K8s Pod / Standalone Worker 中 |
| **Partition** | Task 的计算单元 | 1 个 Partition → 1 个 Task；Partition 是数据切分，Task 是计算执行 |
| **Task** | Executor 内的一个线程 | `executor.cores` 是多少，每个 Executor 就同时跑多少个 Task |
| **Stage** | 一组 Task 的集合 | 所有 Task 执行相同的计算逻辑，处理不同的 Partition |
| **Job** | 一个 Action 触发 | 包含 1+ 个 Stage，Stage 按拓扑序执行 |
| **Application** | 整个 Spark 程序 | 包含 1 个 Driver + N 个 Executor + 多个 Job |

**关键关系**：
```
Application (1个)
  └── Driver (1个) —— 调度者，不执行数据计算
  └── Executor (N个) —— 执行者，每个是独立的 JVM 进程
       └── Task (同时 executor.cores 个线程)
            └── 每个 Task 处理 RDD 的一个 Partition

Physical:
  物理机 (1台或多台)
    └── YARN Container / K8s Pod (资源隔离单元)
         └── JVM Process = Executor (1个)
              └── Thread Pool (executor.cores 个线程)
                   └── Task (由 Driver 调度过来的)
```

**什么是 Container / Pod**：
- YARN Container：资源隔离单元，限制了该 Executor 的 CPU 核数和内存总量（堆 + 堆外）
- K8s Pod：同上，Kubernetes 中的最小部署单元
- 如果 Executor 实际使用的内存超过 Container 限制，会被 YARN/K8s **直接 kill**（Container OOM，不是 JVM OOM！）

### 15.4 Driver 内存结构

Driver 通常不需要太多内存（不处理数据），但如果 `collect()` 或 `broadcast` 了大数据，Driver 也会 OOM。

```
Driver JVM Heap（由 --driver-memory 或 spark.driver.memory 指定）
│
├── Spark 内部组件                     ~ 200MB-500MB
│   ├── DAGScheduler / TaskScheduler  元数据
│   ├── BlockManagerMaster            Executor 状态追踪
│   ├── MapOutputTrackerMaster        Map 输出位置元数据
│   └── LiveListenerBus               UI 事件队列
│
├── Accumulator 变量                   根据业务
│
└── collect() 结果 / broadcast 变量    根据业务
    └── ⚠️ 最大风险点！collect 全量数据或广播大表直接 OOM
```

**配置**：
```scala
spark.driver.memory = 2g       // 默认 1g，生产建议 2-4g
spark.driver.memoryOverhead    // cluster 模式下的堆外内存
spark.driver.cores = 1         // Driver 一般 1 核即可
```

### 15.5 Executor 内存全景（本章核心）

> **最重要的公式**：YARN/K8s Container 总量 = `spark.executor.memory` + `spark.executor.memoryOverhead`

```
Executor JVM Process 总内存 = 堆内 + 堆外

═══════════════════════════════════════════════════════════════
  堆内 (JVM Heap) = spark.executor.memory
  ───────────────────────────────────────────────────────────
  │
  ├── Reserved Memory (300MB, 硬编码在 UnifiedMemoryManager 中)
  │   用途: 防止 OOM 的"安全气垫"，不分配给任何区域
  │
  ├── Spark Memory Pool (占 (Heap - 300MB) × spark.memory.fraction, 默认 0.6)
  │   │
  │   ├── Storage Memory (占 Spark Pool × spark.memory.storageFraction, 默认 0.5)
  │   │   用途: RDD/DataFrame 的 cache/persist、broadcast 变量的存储
  │   │   特点: 可以借给 Execution，但 Execution 需要时会被驱逐（LRU淘汰）
  │   │
  │   └── Execution Memory (Spark Pool 的剩余部分)
  │       用途: Shuffle 排序/聚合的缓冲、Join 的 Hash Table 构建、
  │             排序的中间缓冲、Aggregation 的 Hash Map
  │       特点: *不可被驱逐*（驱逐计算中间数据太复杂）
  │             可以向 Storage 借空闲内存，但 Storage 要用时只能等它释放
  │
  └── User Memory (占 (Heap - 300MB) × (1 - spark.memory.fraction), 默认 0.4)
      用途: 用户代码中的数据结构（UDF 内部对象、mapPartitions 产生的对象）
            RDD 转换操作中的中间对象（row 对象等）
            └── ⚠️ 没有 Spark 管理的 spill 机制！超出直接 OOM

═══════════════════════════════════════════════════════════════
  堆外 (Off-Heap) = spark.executor.memoryOverhead = max(384MB, 10% × executor.memory)
  ───────────────────────────────────────────────────────────
  │
  ├── JVM 自身开销
  │   ├── Code Cache (JIT 编译后的代码缓存)
  │   ├── Metaspace / PermGen (类元数据)
  │   ├── Thread Stacks (每个线程的栈空间，默认 1MB/线程)
  │   │   └── executor.cores=4 至少 4 个 Task 线程 + 若干内部线程 ≈ 10+ MB
  │   └── GC 内部结构
  │
  ├── Netty Direct Buffer (网络 I/O)
  │   用途: Shuffle 数据传输的缓冲区、RPC 通信缓冲区
  │   风险: Shuffle 并发连接过多时，Direct Buffer 会撑爆堆外内存
  │
  └── Optional: Tungsten Off-Heap Memory (spark.memory.offHeap.enabled=true)
      用途: Spark 直接管理堆外 SQL 执行内存
      配置: spark.memory.offHeap.size (需要显著增加 memoryOverhead！)
```

**Storage vs Execution 的动态借还机制**：

```
场景 1: 大量 shuffle 无 cache
  Storage Memory 空闲 → Execution 可以借用全部 Storage 空间
  → Execution Memory 实际可用 ≈ Spark Memory Pool 的 100%

场景 2: 大量 cache 无 shuffle
  Execution Memory 空闲 → Storage 可以借用全部 Execution 空间
  → Storage Memory 实际可用 ≈ Spark Memory Pool 的 100%

场景 3: 同时有 cache 和 shuffle
  Storage 先缓存了一堆数据 → Execution 需要空间
    → 驱逐 Storage 缓存（LRU），把空间让给 Execution
  Execution 用完后归还空间 → Storage 可以重新缓存（但已驱逐的不会恢复）

场景 4: Execution 占满 + User Memory 还在增长
  → User Memory 没有 spill 机制，直接 OOM！（无法自救）
```

**默认值下的内存分配数字（以 8g Executor 为例）**：

```
executor.memory = 8g = 8192MB

Reserved Memory        =  300MB    (3.7%)   ← 硬编码安全气垫
Usable Memory          = 7892MB    (96.3%)  ← 参与后续分配

Spark Memory Pool      = 4735MB    (57.8%)  ← usable × 0.6
  ├── Storage Memory   = 2367MB    (28.9%)  ← Spark Pool × 0.5 (默认)
  └── Execution Memory = 2368MB    (28.9%)  ← Spark Pool 剩余

User Memory            = 3157MB    (38.5%)  ← usable × 0.4

memoryOverhead         =  max(384MB, 819MB) = 819MB  ← 堆外
YARN Container 总量    = 8192 + 819 = 9011MB
```

**生产环境推荐调整**：`spark.memory.storageFraction = 0.3`（减少 Storage，增加 Execution），因为大多数 OOM 是 Execution Memory 不足而非 Storage 不足。

调整后：Execution = 4735 × 0.7 = 3315MB (40.5%)，Storage = 4735 × 0.3 = 1420MB (17.3%)。

### 15.6 Client 模式 vs Cluster 模式

```
Client 模式:
  ┌─────────────┐
  │  你的终端    │ ← Driver 跑在这里（spark-submit 的机器）
  │  [Driver]   │   好处: 可以 println 输出到终端、方便调试
  └──────┬──────┘   坏处: 终端关闭 Driver 就挂
         │ 网络通信
  ┌──────┴──────┐
  │  集群       │
  │ [Executor]  │ ← Executor 跑在集群的 YARN/K8s 节点上
  │ [Executor]  │
  └─────────────┘

Cluster 模式:
  ┌─────────────┐
  │  你的终端    │ ← 只负责提交，提交完就可以关了
  └──────┬──────┘
         │ 提交 jar
  ┌──────┴──────┐
  │  集群       │
  │ [Driver]    │ ← Cluster Manager 分配一个 Container 跑 Driver
  │ [Executor]  │ ← Executor 在同集群的其他节点上
  │ [Executor]  │
  └─────────────┘
```

### 15.7 配置速查

```scala
// === Driver ===
--driver-memory 4g          // Driver JVM 堆内存
--driver-cores 2            // Driver CPU 核数
spark.driver.memoryOverhead = 1g  // cluster 模式下的 Driver 堆外

// === Executor ===
--executor-memory 8g        // 单个 Executor JVM 堆内存
--executor-cores 4          // 单个 Executor 同时跑几个 Task
--num-executors 20          // 静态分配时指定 Executor 数量
spark.executor.memoryOverhead = 2g  // 堆外内存（关键！不够会被 YARN kill）

// === 内存比例（Executor 内） ===
spark.memory.fraction = 0.6         // Spark 内存池占 Heap 比例
spark.memory.storageFraction = 0.3  // Storage 占 Spark 内存池比例（推荐 0.3！）
spark.memory.offHeap.enabled = false // 是否启用堆外（通常不需要）

// === 动态分配 ===
spark.dynamicAllocation.enabled = true
spark.dynamicAllocation.minExecutors = 2
spark.dynamicAllocation.maxExecutors = 200
```

---

## 十六、Join 优化完整指南

> Join 是 Spark SQL 中最昂贵、最复杂的算子，也是调优中收益最大的环节。本章从决策链、物理实现、优化手段三个维度全面覆盖。

### 16.1 Join 策略决策链：Spark 如何选 Join

```
用户 SQL/DataFrame
        ↓
  Catalyst 解析为 Join LogicalPlan
        ↓
  JoinSelection 策略（在 SparkPlanner 中）
        │
        ├─ 一侧 size < autoBroadcastJoinThreshold (默认10MB)?
        │    ↓ YES → BroadcastHashJoinExec  (无 shuffle，最快)
        │
        ├─ Join 条件不是等值 (=)?
        │    ↓ YES → BroadcastNestedLoopJoinExec 或 CartesianProductExec
        │
        ├─ 一侧能被构建为 broadcast (hint)?
        │    ↓ YES → BroadcastHashJoinExec
        │
        ├─ AQE 开启 + 运行时一侧 partition 数据量小?
        │    ↓ YES → ShuffledHashJoinExec  (shuffle + hash，无排序)
        │
        └─ 其它 → SortMergeJoinExec  (shuffle + sort + merge，默认)
```

### 16.2 五种 Join 物理实现的内部机制

#### BroadcastHashJoinExec (BHJ) — 最快，无 Shuffle

```
工作流程：
  1. Driver 端收集小表全部数据（或从文件读取）
  2. 通过 BroadcastManager 发送到所有 Executor 的内存中
  3. 大表的每个 Partition 本地 Hash Lookup 完成 Join
  → 完全消除 Shuffle！大表不需要重新分区

成本: Broadcast 传输 + Hash Table 构建 + Probe
适用: 小表 < 广播阈值
```

**BHJ 内部两种模式**：
- `BroadcastHashJoinExec` (hashed relation broadcast): 构建 Hash Table 后广播
- `BroadcastHashJoinExec` (raw relation broadcast): 不构建 Hash Table 直接广播（适用于 build side 只有 1 行）

#### SortMergeJoinExec (SMJ) — 默认，最通用

```
工作流程：
  1. Shuffle: 两张大表都按 Join Key 重分区 (Exchange)
  2. Sort: 每个 Partition 内按 Join Key 排序
  3. Merge: 两个排序后的迭代器归并，输出匹配行
  4. 如果有不等值条件，在 Merge 后再做过滤

成本: Shuffle(最大头) + Sort + Merge
适用: 大表 Join 大表，默认选择

关键配置:
  spark.sql.sortMergeJoinExec.buffer.spill.threshold = 100000  // 默认 Int.MaxValue 太大!
  spark.sql.join.preferSortMergeJoin = true (默认)
```

#### ShuffledHashJoinExec (SHJ) — AQE 自动选

```
工作流程：
  1. Shuffle: 两边都按 Join Key 重分区 (与 SMJ 相同)
  2. Build: 一侧构建 Hash Table
  3. Probe: 另一侧迭代 Hash Lookup
  → 省掉了 Sort 的开销！

条件: 构建侧的数据量 < spark.sql.autoBroadcastJoinThreshold × spark.sql.shuffledHashJoinFactor (默认 3 倍)
适用: AQE 检测到一侧足够小时自动从 SMJ 转为 SHJ
```

#### BroadcastNestedLoopJoinExec (BNLJ) — 非等值 Join 的最后手段

```
工作流程：
  广播小表 → 对大表每个 Partition，嵌套循环遍历小表所有行
  → O(N×M) 复杂度，极端昂贵！

适用: 非等值条件 (>, <, like 等) 且一侧足够小
注意: 如果两侧都很大 → CartesianProductExec → 灾难性性能
```

### 16.3 Join Hint 体系

```sql
-- 强制 Broadcast
SELECT /*+ BROADCAST(t1) */ * FROM t1 JOIN t2 ON t1.id = t2.id
SELECT /*+ BROADCASTJOIN(t1) */ * FROM t1 JOIN t2 ON t1.id = t2.id

-- 强制 SortMerge
SELECT /*+ MERGE(t1, t2) */ * FROM t1 JOIN t2 ON t1.id = t2.id
SELECT /*+ SHUFFLE_MERGE(t1, t2) */ * FROM t1 JOIN t2 ON t1.id = t2.id

-- 强制 Shuffle Hash
SELECT /*+ SHUFFLE_HASH(t1) */ * FROM t1 JOIN t2 ON t1.id = t2.id

-- 非等值 Join 用 Shuffle Replicate NL
SELECT /*+ SHUFFLE_REPLICATE_NL(t1) */ * FROM t1 JOIN t2 ON t1.id > t2.id
```

**DataFrame API 版本**：

```scala
import org.apache.spark.sql.functions.broadcast
// 强制 Broadcast
bigDF.join(broadcast(smallDF), "key")

// 其它 hint 通过 .hint() 方法
df.hint("broadcast").join(anotherDF, "key")
df.hint("merge").join(anotherDF, "key")
df.hint("shuffle_hash").join(anotherDF, "key")
```

### 16.4 十一个 Join 优化技巧

#### 1. 首选 Broadcast Join

```scala
// 调大广播阈值（10MB 太保守）
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "104857600")  // 100MB
// 但不要超过 Executor Memory 的 30%
```

**判断标准**：在 SQL Tab 的执行计划中看到 `BroadcastHashJoin` 而不是 `SortMergeJoin`。

#### 2. Pre-filter Before Join

```sql
-- ❌ Join 前不过滤
SELECT * FROM big WHERE ... JOIN small ON ...

-- ✅ Join 前各自先做最大程度的过滤
SELECT * FROM (
  SELECT * FROM big WHERE dt = '2026-06-01' AND status = 'active'
) big JOIN (
  SELECT * FROM small WHERE type = 'A' AND region = 'CN'
) small ON big.id = small.id
```

**收益**：减少 Shuffle 数据量 = 减少网络 I/O + 减少排序/聚合开销 + 减少内存占用 = **三重收益**。

#### 3. Skew Join 处理

```scala
// Spark 3.0+ AQE 自动处理（推荐！）
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")

// 手动 Hint（AQE 未开启时）
SELECT /*+ SKEW('t1') */ * FROM t1 JOIN t2 ON t1.key = t2.key
```

#### 4. 小表 Build Side 选择

Spark 自动选择较小的一侧做 build side（构建 Hash Table）。但对于 BHJ，你应确保小表是 build side：

```sql
-- 确保 t1(小表) 在左侧被 broadcast
SELECT /*+ BROADCAST(t1) */ * FROM t1 JOIN t2 ON t1.id = t2.id
```

#### 5. Bucketing (分桶 Join)

当两个表按相同的 Join Key 做相同数量的分桶时，Join 时完全不需要 Exchange/Shuffle：

```sql
-- 写入时做分桶
CREATE TABLE t1 (id INT, name STRING) CLUSTERED BY (id) INTO 256 BUCKETS;
CREATE TABLE t2 (id INT, age INT) CLUSTERED BY (id) INTO 256 BUCKETS;
-- Join 时自动走 Bucketed Join，无 Shuffle!
SELECT * FROM t1 JOIN t2 ON t1.id = t2.id;
```

```scala
// 确保 bucketing 优化生效
spark.conf.set("spark.sql.sources.bucketing.enabled", "true")
spark.conf.set("spark.sql.sources.bucketing.autoConvertToBroadcastJoin.enabled", "true")
```

#### 6. CBO 多表 Join 重排序

```scala
spark.conf.set("spark.sql.cbo.enabled", "true")
spark.conf.set("spark.sql.cbo.joinReorder.enabled", "true")
spark.conf.set("spark.sql.cbo.joinReorder.dp.star.filter", "true")  // 星型模型优化
```

CBO 会基于表统计信息自动选择最优的 Join 顺序（小表先 Join，减少中间结果）。

```sql
-- 手动控制 Join 顺序（CBO 未开启时）
SELECT * FROM small1
  JOIN small2 ON small1.id = small2.id    -- 小表先 Join
  JOIN huge ON small1.key = huge.key      -- 大表最后 Join
```

#### 7. 避免 Cross Join (笛卡尔积)

```sql
-- ❌ 隐式 cross join
SELECT * FROM t1, t2
SELECT * FROM t1 INNER JOIN t2 ON 1 = 1

-- ✅ 明确 Join 条件
SELECT * FROM t1 JOIN t2 ON t1.id = t2.id
```

```scala
// 如果必须 cross join，显式调用并确认
spark.conf.set("spark.sql.crossJoin.enabled", "true")
t1.crossJoin(t2)
```

#### 8. Semi Join / Anti Join 优化

Left Semi Join (`WHERE EXISTS`) 和 Left Anti Join (`WHERE NOT EXISTS`) 比传统 Join + Distinct 快得多：

```sql
-- ❌ 慢：Join + Distinct
SELECT DISTINCT t1.* FROM t1 INNER JOIN t2 ON t1.id = t2.id

-- ✅ 快：Left Semi Join（找到第一个匹配就停止！）
SELECT * FROM t1 WHERE EXISTS (SELECT 1 FROM t2 WHERE t1.id = t2.id)

-- ✅ 等效于
SELECT * FROM t1 LEFT SEMI JOIN t2 ON t1.id = t2.id

-- Anti Join（NOT EXISTS）
SELECT * FROM t1 LEFT ANTI JOIN t2 ON t1.id = t2.id
```

**关键**：Semi/Anti Join 在找到第一个匹配行后就停止对该行的搜索，不需要遍历全部匹配行，也不需要去重。

#### 9. 避免重复扫描做 Join

```scala
// ❌ 同一张表被 Join 多次
df.join(ref1, "key1").join(ref2, "key2").join(ref3, "key3")
// 如果 df 是大表，每次 Join 都重新 Shuffle 一遍 df

// ✅ 缓存 df 或使用 Star-Schema Join（Spark 3.0+）
df.cache()
df.join(ref1, ...).join(ref2, ...).join(ref3, ...)
df.unpersist()
```

#### 10. AQE 动态切换 Join

```scala
spark.conf.set("spark.sql.adaptive.enabled", "true")
// AQE 会在运行时将 SMJ 切换为 BHJ（如果一侧实际数据量比统计数据小）
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "104857600")
// AQE 会将 SMJ 切换为 SHJ（如果一侧小于阈值 × factor）
spark.conf.set("spark.sql.adaptive.shuffledHashJoin.enabled", "true")
```

#### 11. 调整 Join 相关缓冲区

```scala
// SortMergeJoin 的 spill 阈值（默认 Int.MaxValue 太大）
spark.sql.sortMergeJoinExec.buffer.spill.threshold = 100000

// Hash Join build side 的内存比例
spark.sql.join.hash.buildSideMemoryFraction = 0.5  // 默认 0.5

// Broadcast 超时（默认 300s，广播大表时调大）
spark.sql.broadcastTimeout = 600
```

### 16.5 Join 优化检查清单

| 优先级 | 检查项 | 手段 |
|--------|--------|------|
| P0 | 能否用 Broadcast Join？ | 小表调大 `autoBroadcastJoinThreshold` + hint |
| P0 | Join 前是否做了足够的过滤？ | 检查 SQL 中 WHERE 条件位置（应在 JOIN 之前） |
| P0 | 是否有数据倾斜？ | Spark UI → Stage → Shuffle Read Size 分布是否均匀 |
| P1 | 是否可以用 Semi/Anti Join 替代 Join+Distinct？ | EXISTS / NOT EXISTS 改写 |
| P1 | 是否有多表 Join 顺序问题？ | 开启 CBO，小表先 Join |
| P1 | 是否可以分桶？ | 高频 Join 表按同一 key 分桶 |
| P2 | AQE 是否开启？ | `adaptive.enabled=true` + skew/smj 子项 |
| P2 | SortMergeJoin 的 spill 阈值是否过大？ | `sortMergeJoinExec.buffer.spill.threshold` 调小 |
| P3 | 是否避免了 cross join / cartesian？ | 检查执行计划 |
| P3 | 是否避免了同一大表被多次 Shuffle？ | 缓存中间结果 |

---

## 十七、无故障场景下的主动调优方法论

> 作业能跑通、不报错、不超时——但如何继续压榨性能？本章提供一套系统化的"主动调优"探索流程，帮助发现隐藏的优化空间。

### 17.1 核心思想：调优的本质是减少资源浪费

```
Spark 作业的总成本 = CPU 时间 × 机器数 × 运行时

浪费来源：
  1. 数据移动浪费 — Shuffle 数据比实际需要的大
  2. 计算浪费 — 重复计算、不必要的计算
  3. 内存浪费 — 缓存了用不到的数据、内存配置不合理
  4. I/O 浪费 — 不必要的磁盘读写、网络传输
  5. 等待浪费 — Executor 空闲等待、Task 调度延迟
  6. 序列化浪费 — 未注册 Kryo、序列化了不需要的数据
```

### 17.2 主动调优七步法

```
Step 1: 建立基线（Benchmark）
  └── 记录当前作业的关键指标：总耗时、各 Stage 耗时、Shuffle 数据量

Step 2: 审视 SQL/代码质量
  └── 检查"坏味道"：不必要的 UDF、Join 顺序、重复扫描、collect()

Step 3: 审视执行计划
  └── 是否有 SortMergeJoin 可以升级为 BroadcastJoin？
  └── 是否有不必要的 Exchange (Shuffle) 节点？

Step 4: 审视资源配置
  └── Executor 内存/核数/数量是否合理？
  └── Shuffle 分区数是否匹配数据量？

Step 5: 审视 Spark UI 指标
  └── 即使不慢，也要看：Spill 是否为 0、GC 占比、Scheduler Delay

Step 6: 逐项实验、对比基线
  └── 每次只改一个参数，对比改进幅度

Step 7: 固化最优配置
  └── 将验证有效的配置写入生产配置
```

### 17.3 代码/SQL 层面的"坏味道"清单

#### 坏味道 1：不必要的 UDF

```sql
-- ❌ 用 UDF 做了内置函数就能做的事
SELECT my_upper(name) FROM t;  -- 自定义 UDF
-- ✅
SELECT UPPER(name) FROM t;     -- 内置函数
```

**查法**：`explain()` 看不到 UDF 内部细节，但能看到 `BatchEvalPython` 或 `UserDefinedFunction` 节点。如果执行计划中频繁出现这些节点 → 优化空间。

#### 坏味道 2：SELECT * 从不使用的列

```sql
-- ❌ 扫描了 100 列但只用 name, age
SELECT * FROM huge_table WHERE dt = '2026-01-01';
-- ✅ Parquet 列式存储只读需要的列（但仍指定列更好）
SELECT name, age FROM huge_table WHERE dt = '2026-01-01';
```

**查法**：SQL Tab → Query 详情 → scan 阶段看 `number of output rows` 和 columns。如果列很多但下游只用少量列 → 优化空间。

#### 坏味道 3：同一张表被多次扫描

```sql
-- ❌ df 被扫描了三次
INSERT INTO t1 SELECT ... FROM df WHERE type = 'A';
INSERT INTO t2 SELECT ... FROM df WHERE type = 'B';
INSERT INTO t3 SELECT ... FROM df WHERE type = 'C';
-- ✅ 缓存后复用
CACHE TABLE df;
INSERT INTO t1 ...; INSERT INTO t2 ...; INSERT INTO t3 ...;
UNCACHE TABLE df;
```

**查法**：Spark UI → Stage DAG → 同一个 Scan 节点出现在多个 Job 中 → 该 cache。

#### 坏味道 4：不必要的 Shuffle

```scala
// ❌ 无意义的 repartition
df.repartition(200).select("col").filter(...).write.parquet("out")
// repartition 产生 Shuffle，但 select + filter 是窄依赖不需要 Shuffle
// ✅ 只在必要时 partition
df.select("col").filter(...).coalesce(10).write.parquet("out")  // 窄依赖合并
```

**查法**：`explain()` 中看是否有 `Exchange` 节点，确认其上下游是否真的需要数据重分区。

#### 坏味道 5：count() 或 show() 触发不必要的计算

```scala
// ❌ 调试时多次触发计算
df.count()       // Job 1: 全量计算
df.show(10)      // Job 2: 又全量计算一遍（不想用 count 的结果）
df.filter(...).count()  // Job 3: 又算一遍

// ✅ 缓存后统一操作
df.cache()
df.count()      // 触发缓存物化
df.show(10)     // 从缓存读，不重新计算
df.filter(...).count()  // 从缓存读
df.unpersist()
```

### 17.4 资源配置层面的"余量检查"

#### 检查 1：Shuffle 分区数是否匹配数据量

```
公式: shuffle.partitions ≈ total_shuffle_data / 128MB

例: Shuffle Write 总量 = 50GB → shuffle.partitions ≈ 50GB/128MB ≈ 400

如果当前 shuffle.partitions = 200 (默认):
  每个 Task 处理 250MB → 内存压力大、Spill 概率高 → 设为 400-800

如果当前 shuffle.partitions = 2000:
  每个 Task 处理 25MB → 太小，调度开销 > 计算开销 → 减少到 400
```

**查法**：Spark UI → Stage → Shuffle Write 总量 ÷ shuffle.partitions 看单个 partition 大小。

#### 检查 2：Executor 内存利用率

```
Executor 内存利用率 = 实际使用量 / 配置的 executor.memory

如果 < 50%：内存配太大，浪费资源
  → 减少 executor.memory，增加 executor 数量（提高并行度）

如果 > 85%：内存太紧，频繁 GC/Spill
  → 增加 executor.memory 或减少 storageFraction
```

**查法**：Spark UI → Executors → Storage Memory Used + Executors 页面的 Peak Memory。

#### 检查 3：Executor 核数是否合理

```
executor.cores 经验法则:
  - HDFS 数据源: 4-5 核（HDFS 线程数限制，超过 5 核吞吐不再线性增长）
  - S3/对象存储: 可更高（无 HDFS 线程限制）
  - 计算密集型: 不超过物理核数
```

**查法**：Spark UI → Executors → 看每个 Executor 的 Task Time 是否均匀，如果大量 Task 的 Scheduler Delay 很高 → Executor 不够。

### 17.5 执行计划检查法

```scala
// 获取执行计划
df.explain("extended")    // 逻辑 + 物理
df.explain("codegen")     // 物理 + 生成的代码
df.explain("formatted")   // 分段：物理概述 + 每个节点详情
```

**检查要点**：

```
1. 是否有 Scan → Filter 的下推？
   ✅: Scan parquet → Filter → ...     (Filter 在 Scan 内完成)
   ❌: Scan parquet → ... → Filter      (Filter 在 Shuffle 后完成)

2. 是否有 Project 的列裁剪？
   ✅: Scan 只读取需要的列
   ❌: Scan 读取全列，后面再 Project

3. Join 类型是否正确？
   ✅: BroadcastHashJoin (无 Exchange)
   ✅: Bucketed Join (无 Exchange)
   ❌: SortMergeJoin (有 Exchange)，且一侧小于 100MB

4. 是否有不必要的 Exchange？
   看 Exchange 的上游是否有 HashPartitioning 相同的数据→ 可以消除

5. WholeStageCodegen 范围是否足够大？
   ✅: 多个算子被 `== WholeStageCodegen ==` 包裹
   ❌: 每个算子独立，中间有 Exchange 打断
```

### 17.6 Spark UI 中的"余量指标"

即使作业不慢，以下指标也能暴露优化空间：

| 指标 | 当前状态 | 优化空间 | 目标 |
|------|----------|----------|------|
| **Spill (Memory/Disk)** | > 0 | 内存不足，增加 partition 或 memory | Spill = 0 |
| **GC Time / Duration** | > 5% | 内存压力大 | < 5% |
| **Shuffle Write / Input** | > 10x 后续读 | 有重复 Write | 接近 1:1 |
| **Scheduler Delay** | > 500ms avg | Executor 不够或调度慢 | < 100ms |
| **Task 数量 vs Cores** | Task >> Cores × 10 | 调度开销大 | Task ≈ Cores × 2~3 |

### 17.7 实验对比法

```
每次实验只改一个变量：

基线: 当前作业耗时 = T_base，Shuffle Write = S_base，GC Time = G_base

实验 1: spark.sql.shuffle.partitions 从 200 → 400
  → 结果: T1, S1, G1 → 对比 T1 vs T_base

实验 2: 开启 Kryo + 注册自定义类
  → 结果: T2, S2, G2

实验 3: Broadcast 阈值从 10MB → 100MB
  → 结果: T3, S3, G3
  → 执行计划多了 BroadcastHashJoin？Shuffle Write 减少了？

实验 4: storageFraction 从 0.5 → 0.3
  → 结果: T4, G4, Spill4

...

最后: 保留所有有效改进的配置，记录最终的 T / S / G 改善幅度
```

### 17.8 主动调优检查清单（从高收益到低收益）

| 优先级 | 检查项 | 预期收益 | 方法 |
|--------|--------|:---:|------|
| **P0** | SQL 中是否有不必要的 UDF？ | 3-100x | 用内置函数替代 |
| **P0** | 是否有 Join → Broadcast Join 的机会？ | 2-10x | `explain()` + 调大广播阈值 |
| **P0** | Shuffle 分区数是否匹配数据量？ | 20-50% | Stage → Shuffle Write / partitions |
| **P1** | 是否有同一张表被多次扫描？ | 20-50% | Stage DAG 中同一个 Scan 节点多次出现 |
| **P1** | 是否有不必要的 Exchange？ | 10-30% | `explain()` 检查 |
| **P1** | Kryo 是否注册了自定义类？ | 10-30% | 检查 `spark.kryo.registrationRequired` |
| **P2** | GC Time 占比是否过高？ | 5-20% | Stage → Summary Metrics → GC Time |
| **P2** | Spill 是否为 0？ | 5-15% | Stage → Spill 指标 |
| **P2** | CBO + 统计信息是否就绪？ | 0-30% | `ANALYZE TABLE` + CBO 配置 |
| **P3** | 文件格式是否最优？ | 10-50% | Parquet/ORC vs Text/JSON |
| **P3** | executor.cores / memory / overhead 是否合理？ | 5-15% | Spark UI Executors |

### 17.9 一句话总结

> **主动调优 = 用 Spark UI + explain() 对比"实际做的"和"理论最优应该做的"之间的差距，然后用最小的改动消除差距。**

最经济的优化路径：先看 SQL 能不能写更好 → 再看配置能不能更匹配数据特征 → 最后再考虑加资源。

