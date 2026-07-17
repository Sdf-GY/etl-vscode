# ETL Learning Lab 🧪

**纯 Java 17 + 大数据组件 ETL 学习项目**

```
源数据库 → Kafka Producer → Kafka Topic(raw) → Flink Job → Kafka Topic(processed) → Consumer → 目标数据库
                                                    ↓
                                               HDFS (数据湖)
```

## 技术栈

| 组件 | 版本 | 用途 |
|------|------|------|
| JDK | 17.0.2 | 开发语言 |
| Maven | 3.9.6 | 构建管理 |
| Apache Kafka | 3.7.0 | 消息队列，解耦 ETL 各阶段 |
| Apache Flink | 1.18.1 | 流/批处理引擎，核心 ETL 转换 |
| Hadoop HDFS | 3.3.6 | 数据湖存储 |
| Apache Avro | 1.11.4 | 数据序列化 |
| H2 Database | 2.2.224 | 内嵌数据库（零安装） |
| Docker Compose | - | 基础设施编排 |

## 项目结构

```
etl-learning-lab/
├── pom.xml                    # 父 POM
├── docker-compose.yml         # Kafka + Zookeeper + HDFS
├── common/                    # 共享模块
│   └── model/     UserBehavior, EnrichedRecord
│   └── config/    ETLConfig
│   └── serde/     AvroSerde, JsonSerde
│   └── util/      HDFSWriter, HDFSReader, Metrics
├── producer/                  # 生产者模块
│   └── DataGenerator, KafkaPublisher, ProducerApp
├── flink-job/                 # Flink 转换模块（核心）
│   └── source/    KafkaSourceBuilder
│   └── transform/ Validation, Enrichment, Dedup
│   └── sink/      KafkaSink, HDFSSink
└── consumer/                  # 消费者模块
    └── KafkaSubscriber, TargetDBWriter, BatchInsertManager, ConsumerApp
```

## 快速开始

### 1. 编译项目

```bash
cd etl-learning-lab
mvn clean package -DskipTests
```

### 2. 启动基础设施

```bash
docker compose up -d
```

等待 Kafka 和 HDFS 就绪（约 30 秒），验证：

```bash
# 检查 Kafka
docker exec etl-kafka kafka-topics --bootstrap-server localhost:9092 --list

# 检查 HDFS Web UI
# 浏览器打开: http://localhost:9870
```

### 3. 运行 ETL Pipeline

```bash
# === 批量模式（一次性处理） ===

# Step 1: 启动 Producer - 生成 5000 条数据并推送到 Kafka
java -jar producer/target/producer.jar --mode batch --count 5000

# Step 2: 启动 Flink Job - 消费数据并转换
java -jar flink-job/target/flink-job.jar --mode batch

# Step 3: 启动 Consumer - 消费处理后的数据写入数据库
java -jar consumer/target/consumer.jar --batch-mode
```

```bash
# === 流式模式（持续处理） ===

# 终端 1: Producer（每 100ms 生成一条数据）
java -jar producer/target/producer.jar --mode stream --sleep-ms 100

# 终端 2: Flink Job（持续转换）
java -jar flink-job/target/flink-job.jar --mode stream

# 终端 3: Consumer（持续消费，Ctrl+C 停止）
java -jar consumer/target/consumer.jar
```

### 4. 停止基础设施

```bash
docker compose down
```

## Flink ETL Pipeline

```
Kafka(raw-user-behavior)
  │ Avro 反序列化
  ▼
ValidationMapFunction       ← 过滤无效/脏数据
  │
  ▼
EnrichmentMapFunction       ← 添加衍生字段
  │ (behaviorValue, region, isWeekend, recordHash)
  ▼
DedupKeyedProcessFunction   ← KeyedState 去重（60s 窗口）
  │
  ├──▶ Kafka Sink (processed-user-behavior)  ← 下游消费
  └──▶ HDFS Sink (/etl/data/yyyy-MM-dd/)     ← 数据湖
```

## 关键特性

- **Checkpoint 容错**：Flink 每 10s 做 Checkpoint，故障恢复从最近 Checkpoint 重启
- **Exactly-Once 语义**：Kafka → Kafka 路径保障精确一次
- **At-Least-Once 语义**：Consumer 先写 DB 再 commit offset
- **批量写入**：Consumer 500 条/批写入，提升性能
- **Avro 序列化**：紧凑二进制格式，支持 Schema 演化
- **HDFS 数据湖**：Flink 在 Checkpoint 时原子性提交文件

## 配置说明

核心配置在 `common/src/main/resources/application.properties`：

```properties
kafka.bootstrap.servers=localhost:9092
kafka.raw.topic=raw-user-behavior
kafka.processed.topic=processed-user-behavior
hdfs.uri=hdfs://localhost:9000
flink.parallelism=2
batch.size=500
producer.count=5000
```

## 如果不启动 Docker

项目支持**无 Docker 模式**：
- HDFS 自动回退为本地文件系统（`file:///` scheme）
- 修改 `hdfs.uri` 为 `file:///tmp/etl-hdfs` 即可
- Kafka 仍需单独运行（或在虚拟机上）

```properties
# 本地模式配置
hdfs.uri=file:///tmp/etl-hdfs
kafka.bootstrap.servers=your-vm-ip:9092
```
