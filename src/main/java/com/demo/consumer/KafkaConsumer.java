package com.demo.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class KafkaConsumer {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumer.class);
    private static final AtomicLong totalConsumed = new AtomicLong(0);

    // ==================== 批量消费（推荐，高吞吐） ====================
    @KafkaListener(
            topics = "${kafka.topic.demo}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        if (records.isEmpty()) return;

        long batchStart = System.currentTimeMillis();
        int count = records.size();
        totalConsumed.addAndGet(count);

        logger.info("【批量消费】本次拉取 {} 条，累计已消费 {} 条", count, totalConsumed.get());

        // 处理每条消息
        for (ConsumerRecord<String, String> record : records) {
            processRecord(record);
        }

        // 手动提交偏移量（在处理完成后）
        ack.acknowledge();

        long cost = System.currentTimeMillis() - batchStart;
        logger.info("【批量消费完成】处理 {} 条，耗时 {} ms，平均 {} 条/秒",
                count, cost, count * 1000L / Math.max(cost, 1));
    }

    // ==================== 单条消费（调试用） ====================
    @KafkaListener(
            topics = "${kafka.topic.demo}",
            groupId = "${spring.kafka.consumer.group-id}-single",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeSingle(ConsumerRecord<String, String> record, Acknowledgment ack) {
        logger.debug("【单条消费】key={} value={} partition={} offset={}",
                record.key(), record.value(), record.partition(), record.offset());
        processRecord(record);
        ack.acknowledge();
    }

    // ==================== 消息处理逻辑（子类可重写） ====================
    protected void processRecord(ConsumerRecord<String, String> record) {
        // TODO: 根据业务需求实现具体处理逻辑
        // 例如：写入 ES、发送告警、更新缓存等
        if (logger.isDebugEnabled()) {
            logger.debug("处理消息: topic={} partition={} offset={} key={}",
                    record.topic(), record.partition(), record.offset(), record.key());
        }
    }

    // ==================== 统计信息 ====================
    public long getTotalConsumed() {
        return totalConsumed.get();
    }

    public void resetStats() {
        totalConsumed.set(0);
        logger.info("消费统计已重置");
    }
}
