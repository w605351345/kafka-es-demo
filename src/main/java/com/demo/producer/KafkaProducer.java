package com.demo.producer;

import com.demo.model.DataModel;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import org.springframework.util.concurrent.ListenableFuture;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@Component
public class KafkaProducer {

    private static final Logger logger = LoggerFactory.getLogger(KafkaProducer.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Value("${kafka.topic.demo}")
    private String topic;

    // ==================== 同步发送 ====================
    public SendResult<String, String> sendSync(String topic, String key, String value) {
        try {
            ListenableFuture<SendResult<String, String>> future = kafkaTemplate.send(topic, key, value);
            SendResult<String, String> result = future.get(10, TimeUnit.SECONDS);
            logger.info("同步发送成功 topic={} partition={} offset={}",
                    topic, result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            return result;
        } catch (Exception e) {
            logger.error("同步发送失败 topic={} error={}", topic, e.getMessage());
            throw new RuntimeException("Kafka send failed", e);
        }
    }

    // ==================== 异步发送 ====================
    public void sendAsync(String topic, String key, String value) {
        kafkaTemplate.send(topic, key, value).addCallback(
                success -> logger.info("异步发送成功 topic={} partition={} offset={}",
                        topic, success.getRecordMetadata().partition(),
                        success.getRecordMetadata().offset()),
                failure -> logger.error("异步发送失败 topic={} error={}", topic, failure.getMessage())
        );
    }

    // ==================== 批量发送（高吞吐核心） ====================
    public void sendBatch(String topic, List<String> records) {
        records.forEach(record ->
                kafkaTemplate.send(topic, UUID.randomUUID().toString(), record)
        );
        kafkaTemplate.flush(); // 关键：手动刷新缓冲区，立即发送
        logger.info("批量发送完成，共 {} 条", records.size());
    }

    // ==================== 发送 DataModel 对象 ====================
    public void sendDataModel(String topic, DataModel model) {
        try {
            String json = objectMapper.writeValueAsString(model);
            sendAsync(topic, model.getId(), json);
        } catch (JsonProcessingException e) {
            logger.error("序列化 DataModel 失败: {}", e.getMessage());
        }
    }

    // ==================== 生成模拟数据并发送（测试用） ====================
    public void sendMockData(int count) {
        logger.info("开始生成并发送 {} 条模拟数据...", count);
        long start = System.currentTimeMillis();

        for (int i = 0; i < count; i++) {
            DataModel model = new DataModel(
                    UUID.randomUUID().toString(),
                    "user_event",
                    Map.of(
                            "userId", "user_" + (i % 10000),
                            "action", "click",
                            "page", "/product/" + (i % 1000),
                            "amount", Math.random() * 1000
                    )
            );
            sendDataModel(topic, model);

            if (i > 0 && i % 10000 == 0) {
                logger.info("已发送 {} 条...", i);
            }
        }

        kafkaTemplate.flush();
        long cost = System.currentTimeMillis() - start;
        logger.info("发送完成，{} 条数据，耗时 {} ms，平均 {} 条/秒",
                count, cost, count * 1000L / Math.max(cost, 1));
    }

    // ==================== 默认 topic 发送 ====================
    public void send(String key, String value) {
        sendAsync(topic, key, value);
    }

    public SendResult<String, String> sendSync(String key, String value) {
        return sendSync(topic, key, value);
    }
}
