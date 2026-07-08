package com.demo.controller;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import com.demo.pipeline.KafkaToEsPipeline;
import com.demo.pipeline.KafkaToEsPipeline.PipelineStats;
import com.demo.producer.KafkaProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class DemoController {

    @Autowired
    private KafkaProducer kafkaProducer;

    @Autowired
    private KafkaToEsPipeline pipeline;

    @Autowired
    private ElasticsearchClient esClient;

    // ==================== 生产者接口 ====================

    /**
     * POST /api/send
     * 发送单条消息到 Kafka
     */
    @PostMapping("/send")
    public Map<String, Object> send(@RequestParam String message,
                                     @RequestParam(required = false) String key) {
        kafkaProducer.send(key, message);
        return Map.of("status", "ok", "message", "消息已发送", "data", message);
    }

    /**
     * POST /api/send/batch
     * 批量发送消息
     */
    @PostMapping("/send/batch")
    public Map<String, Object> sendBatch(@RequestParam(defaultValue = "1000") int count) {
        long start = System.currentTimeMillis();
        kafkaProducer.sendMockData(count);
        long cost = System.currentTimeMillis() - start;

        return Map.of(
                "status", "ok",
                "count", count,
                "costMs", cost,
                "tps", count * 1000L / Math.max(cost, 1)
        );
    }

    // ==================== 管道接口 ====================

    /**
     * POST /api/pipeline/flush
     * 手动触发 ES 刷新
     */
    @PostMapping("/pipeline/flush")
    public Map<String, Object> flush() {
        pipeline.forceFlush();
        return Map.of("status", "ok", "message", "已触发 ES 刷新");
    }

    /**
     * GET /api/stats
     * 获取统计信息（含去重统计）
     */
    @GetMapping("/stats")
    public Map<String, Object> stats() {
        PipelineStats s = pipeline.getStats();
        Map<String, Object> result = new HashMap<>();
        result.put("totalConsumed", s.totalConsumed());
        result.put("totalWritten", s.totalWritten());
        result.put("totalFailed", s.totalFailed());
        result.put("bufferSize", s.bufferSize());
        result.put("bloomEstimatedCount", s.bloomEstimatedCount());
        result.put("deduplication", Map.of(
                "totalDuplicate", s.totalDuplicate(),
                "bloomFiltered", s.totalBloomFiltered(),
                "redisFiltered", s.totalRedisFiltered(),
                "summary", s.getDeduplicationSummary()
        ));
        result.put("successRate", s.totalWritten() + s.totalFailed() > 0
                ? String.format("%.2f%%", s.totalWritten() * 100.0 / (s.totalWritten() + s.totalFailed()))
                : "N/A"
        );
        return result;
    }

    /**
     * GET /api/dedup/stats
     * 专门查看去重统计
     */
    @GetMapping("/dedup/stats")
    public Map<String, Object> dedupStats() {
        PipelineStats s = pipeline.getStats();
        return Map.of(
                "totalDuplicate", s.totalDuplicate(),
                "bloomFiltered", s.totalBloomFiltered(),
                "redisFiltered", s.totalRedisFiltered(),
                "bloomEstimatedCount", s.bloomEstimatedCount(),
                "summary", s.getDeduplicationSummary(),
                "efficiency", s.totalDuplicate() > 0
                        ? String.format("%.1f%% 重复率被布隆过滤器拦截",
                                s.totalBloomFiltered() * 100.0 / s.totalDuplicate())
                        : "N/A"
        );
    }

    // ==================== ES 查询接口 ====================

    /**
     * GET /api/es/search
     * 搜索 ES
     */
    @GetMapping("/es/search")
    public Map<String, Object> search(
            @RequestParam(required = false) String keyword,
            @RequestParam(defaultValue = "0") int from,
            @RequestParam(defaultValue = "10") int size) {

        try {
            SearchResponse<Map> response = esClient.search(s -> s
                            .index("demo-index")
                            .query(q -> q
                                    .matchAll(m -> m)
                            )
                            .from(from)
                            .size(size),
                    Map.class
            );

            List<Map<String, Object>> results = response.hits().hits().stream()
                    .map(Hit::source)
                    .toList();

            return Map.of(
                    "status", "ok",
                    "total", response.hits().total() != null ? response.hits().total().value() : 0,
                    "took", response.took(),
                    "results", results
            );
        } catch (Exception e) {
            return Map.of("status", "error", "message", e.getMessage());
        }
    }

    /**
     * GET /api/es/count
     * 获取索引文档数量
     */
    @GetMapping("/es/count")
    public Map<String, Object> count() {
        try {
            long count = esClient.count(c -> c.index("demo-index")).count();
            return Map.of("status", "ok", "count", count);
        } catch (Exception e) {
            return Map.of("status", "error", "message", e.getMessage());
        }
    }

    // ==================== 健康检查 ====================

    @GetMapping("/health")
    public Map<String, Object> health() {
        Map<String, Object> result = new HashMap<>();
        result.put("status", "UP");
        result.put("producer", "OK");
        result.put("pipeline", "OK");
        return result;
    }
}
