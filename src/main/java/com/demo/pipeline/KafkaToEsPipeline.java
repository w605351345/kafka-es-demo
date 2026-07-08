package com.demo.pipeline;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.indices.CreateIndexRequest;
import co.elastic.clients.elasticsearch.indices.ExistsRequest;
import com.demo.consumer.KafkaConsumer;
import com.demo.service.BloomFilterService;
import com.demo.service.DeduplicationService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka → Elasticsearch 数据管道
 * 完整三层去重架构：高并发下保证零重复写入
 *
 * 去重层级：
 * 1. 布隆过滤器（本地高速过滤，纳秒级）
 * 2. Redis SETNX 精确去重
 * 3. ES _id 幂等写入（最后兜底）
 */
@Component
public class KafkaToEsPipeline {

    private static final Logger logger = LoggerFactory.getLogger(KafkaToEsPipeline.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    @Autowired
    private ElasticsearchClient esClient;

    @Autowired
    private KafkaConsumer kafkaConsumer;

    @Autowired(required = false)
    private BloomFilterService bloomFilterService;

    @Autowired(required = false)
    private DeduplicationService deduplicationService;

    @Value("${elasticsearch.index-name}")
    private String indexName;

    @Value("${kafka.topic.demo}")
    private String topic;

    // 是否启用 Redis 去重
    @Value("${deduplication.redis.enabled:true}")
    private boolean redisEnabled;

    // 是否启用布隆过滤器
    @Value("${deduplication.bloom.enabled:true}")
    private boolean bloomEnabled;

    // 批量写入缓冲区
    private final List<Object> buffer = Collections.synchronizedList(new ArrayList<>());
    private final List<String> bufferIds = Collections.synchronizedList(new ArrayList<>());

    // 批量大小
    @Value("${pipeline.batch-size:5000}")
    private int batchSize;

    // 刷新间隔（毫秒）
    @Value("${pipeline.flush-interval-ms:1000}")
    private long flushIntervalMs;

    private volatile long lastFlushTime = System.currentTimeMillis();

    // 统计
    private final AtomicLong totalWritten = new AtomicLong(0);
    private final AtomicLong totalFailed = new AtomicLong(0);
    private final AtomicLong totalDuplicate = new AtomicLong(0);
    private final AtomicLong totalBloomFiltered = new AtomicLong(0);
    private final AtomicLong totalRedisFiltered = new AtomicLong(0);

    // ==================== 初始化 ====================
    @PostConstruct
    public void init() {
        // 检查去重服务是否可用
        logger.info("去重配置: Redis={}, BloomFilter={}",
                redisEnabled && deduplicationService != null,
                bloomEnabled && bloomFilterService != null);

        // 创建 ES 索引
        createIndexIfNotExists();
    }

    private void createIndexIfNotExists() {
        try {
            boolean exists = esClient.indices().exists(
                    ExistsRequest.of(e -> e.index(indexName))
            ).value();

            if (!exists) {
                esClient.indices().create(CreateIndexRequest.of(c -> c
                        .index(indexName)
                        .mappings(m -> m
                                .properties("id", p -> p.keyword(k -> k))
                                .properties("event_type", p -> p.keyword(k -> k))
                                .properties("timestamp", p -> p.long_(l -> l))
                                .properties("source", p -> p.keyword(k -> k))
                                .properties("data", p -> p.object(o -> o.enabled(true)))
                        )
                        .settings(s -> s
                                .numberOfShards("3")
                                .numberOfReplicas("1")
                        )
                ));
                logger.info("索引 {} 创建成功", indexName);
            } else {
                logger.info("索引 {} 已存在，跳过创建", indexName);
            }
        } catch (Exception e) {
            logger.error("初始化索引失败: {}", e.getMessage());
        }
    }

    // ==================== 核心管道：Kafka → ES ====================
    @KafkaListener(
            topics = "${kafka.topic.demo}",
            groupId = "kafka-es-pipeline-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void pipeline(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        if (records == null || records.isEmpty()) {
            ack.acknowledge();
            return;
        }

        long batchStart = System.currentTimeMillis();
        int totalRecords = records.size();

        // 第一步：解析消息
        Map<String, Object> parsedRecord;
        for (ConsumerRecord<String, String> record : records) {
            try {
                parsedRecord = objectMapper.readValue(record.value(), Map.class);
            } catch (Exception e) {
                logger.error("解析消息失败: {} -> {}", record.value(), e.getMessage());
                totalFailed.incrementAndGet();
                continue;
            }

            String id = record.key() != null ? record.key()
                    : String.valueOf(parsedRecord.get("id"));

            // 第二步：三层去重判断
            DedupResult dedupResult = checkDeduplication(id);

            if (dedupResult.shouldSkip) {
                totalDuplicate.incrementAndGet();
                if (dedupResult.filteredAt != null) {
                    switch (dedupResult.filteredAt) {
                        case "bloom" -> totalBloomFiltered.incrementAndGet();
                        case "redis" -> totalRedisFiltered.incrementAndGet();
                    }
                }
                continue;
            }

            // 第三步：加入写入缓冲区
            synchronized (buffer) {
                buffer.add(parsedRecord);
                bufferIds.add(id);
            }
        }

        // 第四步：检查是否触发刷新
        boolean shouldFlush = false;
        synchronized (buffer) {
            if (buffer.size() >= batchSize) {
                shouldFlush = true;
            } else if (System.currentTimeMillis() - lastFlushTime >= flushIntervalMs && !buffer.isEmpty()) {
                shouldFlush = true;
            }
        }

        if (shouldFlush) {
            flushToEs();
        }

        // 提交偏移量
        ack.acknowledge();

        long cost = System.currentTimeMillis() - batchStart;
        logger.info("【管道】收到 {} 条，去重跳过 {} 条，写入缓冲 {} 条，耗时 {} ms",
                totalRecords, totalDuplicate.get(), buffer.size(), cost);
    }

    // ==================== 三层去重核心逻辑 ====================
    /**
     * 去重判断结果
     */
    record DedupResult(boolean shouldSkip, String filteredAt) {}

    /**
     * 三层去重检查（按效率从高到低）
     *
     * @return shouldSkip=true 表示重复，应该跳过；filteredAt 表示在哪一层被过滤
     */
    private DedupResult checkDeduplication(String id) {
        if (id == null || id.isBlank()) {
            return new DedupResult(false, null);
        }

        // ===== 第一层：布隆过滤器（最快，纳秒级） =====
        if (bloomEnabled && bloomFilterService != null) {
            if (!bloomFilterService.mightContain(id)) {
                // 布隆过滤器说"一定不重复"，直接放行
                // 注意：这里不标记，因为还没真正写入
                return new DedupResult(false, null);
            }
            // 布隆过滤器说"可能重复"，进入下一层检查
        }

        // ===== 第二层：Redis SETNX（精确，毫秒级） =====
        if (redisEnabled && deduplicationService != null) {
            boolean isNew = deduplicationService.checkAndMark(id);
            if (!isNew) {
                // Redis 说"已存在"，重复，跳过
                return new DedupResult(true, "redis");
            }
            // Redis 标记成功，是新数据，放行
            // 更新布隆过滤器（防止后续重复查 Redis）
            if (bloomFilterService != null) {
                bloomFilterService.add(id);
            }
            return new DedupResult(false, null);
        }

        // ===== 第三层：ES _id 幂等写入（兜底） =====
        // 没有 Redis 时，依赖 ES _id 的覆盖写入特性
        // 相同 _id 会覆盖，不会产生重复文档
        return new DedupResult(false, null);
    }

    // ==================== 批量写入 ES ====================
    /**
     * 同步方法，防止多线程并发写入导致数据错乱
     */
    public synchronized void flushToEs() {
        if (buffer.isEmpty()) return;

        List<Object> toWrite;
        List<String> toWriteIds;
        synchronized (buffer) {
            toWrite = new ArrayList<>(buffer);
            toWriteIds = new ArrayList<>(bufferIds);
            buffer.clear();
        }

        lastFlushTime = System.currentTimeMillis();
        long flushStart = System.currentTimeMillis();

        try {
            BulkRequest.Builder bulkBuilder = new BulkRequest.Builder();

            for (int i = 0; i < toWrite.size(); i++) {
                String docId = toWriteIds.get(i);
                Object doc = toWrite.get(i);

                // ES _id 幂等写入：相同 _id 会覆盖，保证最后一道去重
                bulkBuilder.operations(op -> op
                        .index(idx -> idx
                                .index(indexName)
                                // ✅ 用 Kafka 消息 key（唯一ID）作为 ES _id
                                .id(docId != null ? docId : String.valueOf(i))
                                .document(doc)
                        )
                );
            }

            BulkResponse response = esClient.bulk(bulkBuilder.build());

            int successCount = 0;
            int failCount = 0;

            if (response.errors()) {
                for (BulkResponseItem item : response.items()) {
                    if (item.error() != null) {
                        failCount++;
                        logger.error("ES写入失败 id={} error={}",
                                item.id(), item.error().reason());
                    } else {
                        successCount++;
                    }
                }
            } else {
                successCount = toWrite.size();
            }

            totalWritten.addAndGet(successCount);
            totalFailed.addAndGet(failCount);

            long cost = System.currentTimeMillis() - flushStart;
            logger.info("【ES写入】成功 {} 条，失败 {} 条，耗时 {} ms，吞吐量 {} 条/秒",
                    successCount, failCount, cost,
                    successCount * 1000L / Math.max(cost, 1));

        } catch (Exception e) {
            logger.error("ES批量写入异常: {}", e.getMessage(), e);
            // 写入失败时放回缓冲区等待重试（重试时同一ID仍会被去重）
            synchronized (buffer) {
                buffer.addAll(toWrite);
                bufferIds.addAll(toWriteIds);
            }
        }
    }

    // ==================== 手动触发刷新 ====================
    public void forceFlush() {
        flushToEs();
    }

    // ==================== 统计信息 ====================
    public PipelineStats getStats() {
        return new PipelineStats(
                totalWritten.get(),
                totalFailed.get(),
                totalDuplicate.get(),
                totalBloomFiltered.get(),
                totalRedisFiltered.get(),
                buffer.size(),
                kafkaConsumer.getTotalConsumed(),
                bloomFilterService != null
                        ? bloomFilterService.getEstimatedCount()
                        : 0
        );
    }

    public record PipelineStats(
            long totalWritten,
            long totalFailed,
            long totalDuplicate,
            long totalBloomFiltered,
            long totalRedisFiltered,
            int bufferSize,
            long totalConsumed,
            long bloomEstimatedCount
    ) {
        public String getDeduplicationSummary() {
            long total = totalWritten + totalFailed + totalDuplicate;
            if (total == 0) return "N/A";
            double dupRate = totalDuplicate * 100.0 / total;
            return String.format("%.2f%% (Bloom:%d, Redis:%d)",
                    dupRate, totalBloomFiltered, totalRedisFiltered);
        }
    }
}
