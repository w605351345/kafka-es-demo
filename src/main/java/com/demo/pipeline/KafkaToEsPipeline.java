package com.demo.pipeline;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.IndexResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.indices.CreateIndexRequest;
import co.elastic.clients.elasticsearch.indices.ExistsRequest;
import com.demo.consumer.KafkaConsumer;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class KafkaToEsPipeline {

    private static final Logger logger = LoggerFactory.getLogger(KafkaToEsPipeline.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    @Autowired
    private ElasticsearchClient esClient;

    @Autowired
    private KafkaConsumer kafkaConsumer;

    @Value("${elasticsearch.index-name}")
    private String indexName;

    @Value("${kafka.topic.demo}")
    private String topic;

    // 批量写入缓冲区
    private final List<Object> buffer = new ArrayList<>();
    private final List<String> bufferIds = new ArrayList<>();

    // 批量大小配置
    @Value("${pipeline.batch-size:5000}")
    private int batchSize;

    // 刷新间隔配置（毫秒）
    @Value("${pipeline.flush-interval-ms:1000}")
    private long flushIntervalMs;

    private long lastFlushTime = System.currentTimeMillis();

    // 统计
    private final AtomicLong totalWritten = new AtomicLong(0);
    private final AtomicLong totalFailed = new AtomicLong(0);

    // ==================== 初始化：创建索引 ====================
    @PostConstruct
    public void init() {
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
                logger.info("索引 {} 已存在", indexName);
            }
        } catch (Exception e) {
            logger.error("初始化索引失败: {}", e.getMessage());
        }
    }

    // ==================== Kafka → ES 核心管道 ====================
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

        int count = records.size();
        long batchStart = System.currentTimeMillis();

        logger.info("【管道】收到 {} 条消息，开始写入 ES...", count);

        // 解析并加入缓冲区
        for (ConsumerRecord<String, String> record : records) {
            try {
                Map<String, Object> doc = objectMapper.readValue(record.value(), Map.class);
                synchronized (buffer) {
                    buffer.add(doc);
                    bufferIds.add(record.key() != null ? record.key() : String.valueOf(doc.get("id")));
                }
            } catch (Exception e) {
                logger.error("解析消息失败: {} -> {}", record.value(), e.getMessage());
                totalFailed.incrementAndGet();
            }
        }

        // 检查是否需要刷新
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
        logger.info("【管道】处理完成，耗时 {} ms", cost);
    }

    // ==================== 批量写入 ES ====================
    public synchronized void flushToEs() {
        if (buffer.isEmpty()) return;

        List<Object> toWrite;
        List<String> toWriteIds;
        synchronized (buffer) {
            toWrite = new ArrayList<>(buffer);
            toWriteIds = new ArrayList<>(bufferIds);
            buffer.clear();
            bufferIds.clear();
        }

        lastFlushTime = System.currentTimeMillis();
        long flushStart = System.currentTimeMillis();

        try {
            BulkRequest.Builder bulkBuilder = new BulkRequest.Builder();

            for (int i = 0; i < toWrite.size(); i++) {
                String docId = toWriteIds.get(i);
                Object doc = toWrite.get(i);
                bulkBuilder.operations(op -> op
                        .index(idx -> idx
                                .index(indexName)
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
                        logger.error("ES写入失败 id={} error={}", item.id(), item.error().reason());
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
            // 写入失败时放回缓冲区，后续重试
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
                buffer.size(),
                kafkaConsumer.getTotalConsumed()
        );
    }

    public record PipelineStats(long totalWritten, long totalFailed, int bufferSize, long totalConsumed) {}
}
