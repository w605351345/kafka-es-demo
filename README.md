# Kafka + Elasticsearch 高吞吐数据管道 Demo

> 完整的 Spring Boot + Kafka + ES 实时流处理示例，支持千万级数据吞吐与查询。

## 项目结构

```
kafka-es-demo/
├── pom.xml                          # Maven 依赖配置
├── config.yaml                      # 配置文件
├── src/main/java/com/demo/
│   ├── DemoApplication.java         # 启动类
│   ├── config/
│   │   ├── KafkaConfig.java         # Kafka 生产者/消费者配置
│   │   └── ElasticsearchConfig.java # ES 客户端配置
│   ├── model/
│   │   └── DataModel.java           # 数据模型
│   ├── producer/
│   │   └── KafkaProducer.java       # 生产者（同步/异步/批量）
│   ├── consumer/
│   │   └── KafkaConsumer.java       # 消费者（批量消费）
│   └── pipeline/
│       └── KafkaToEsPipeline.java   # Kafka → ES 数据管道
└── src/main/resources/
    └── application.yml              # Spring Boot 配置
```

## 快速开始

### 1. 安装依赖

```bash
# Kafka (Docker 快速启动)
docker run -d --name kafka -p 9092:9092 -p 2181:2181 \
  -e ADVERTISED_HOST=localhost \
  -e ADVERTISED_PORT=9092 \
  -e NUM_PARTITIONS=10 \
  ches/kafka

# Elasticsearch (Docker 快速启动)
docker run -d --name es -p 9200:9200 -p 9300:9300 \
  -e "discovery.type=single-node" \
  -e "ES_JAVA_OPTS=-Xms512m -Xmx512m" \
  elasticsearch:8.11.0
```

### 2. 修改配置

编辑 `config.yaml` 或 `src/main/resources/application.yml`：

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
  elasticsearch:
    uris: http://localhost:9200
```

### 3. 编译运行

```bash
mvn clean package -DskipTests
java -jar target/kafka-es-demo-1.0.0.jar
```

### 4. 验证

```bash
# 发送测试消息
curl -X POST http://localhost:8080/api/send?message=hello

# 查询 ES
curl http://localhost:9200/demo-index/_search

# 查看监控
curl http://localhost:8080/api/stats
```

## 核心功能

### Kafka 生产者
- 同步发送（带回调）
- 异步发送（高吞吐）
- 批量发送（`batch.size` + `linger.ms` 优化）

### Kafka 消费者
- 批量拉取（`max.poll.records`）
- 多线程消费（`setConcurrency`）
- 手动提交偏移量（Exactly-Once 支持）

### Kafka → Elasticsearch 管道
- 批量消费 + Bulk API 写入
- 缓冲区满自动刷新
- 失败重试机制
- 偏移量提交同步

## 高吞吐优化要点

| 参数 | 说明 | 推荐值 |
|------|------|--------|
| `batch.size` | 单批次大小 | 16384 (16KB) |
| `linger.ms` | 等待凑batch时间 | 5ms |
| `acks` | 可靠性 | `all` |
| `max.poll.records` | 每次拉取条数 | 500 |
| `buffer.memory` | 内存缓冲区 | 32MB |
| `setConcurrency` | 消费者并发数 | CPU核数×2 |

## API 接口

| 接口 | 方法 | 说明 |
|------|------|------|
| `/api/send` | POST | 发送单条消息 |
| `/api/send/batch` | POST | 批量发送消息 |
| `/api/stats` | GET | 查看消费统计 |
| `/api/es/search` | GET | ES 搜索接口 |

## License

MIT
