package com.demo.service;

import com.google.common.hash.Funnel;
import com.google.common.hash.BloomFilter;
import jakarta.annotation.PostConstruct;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 本地布隆过滤器
 * 用于高速过滤绝大多数重复数据，减少 Redis 查询压力
 *
 * 特点：
 * - 内存中判断，速度极快（纳秒级）
 * - 允许一定误判率（0.1%），不影响正确性
 * - 不会漏判（说不在就一定不在）
 */
@Service
public class BloomFilterService {

    // 预期数据规模：千万级别
    private static final int EXPECTED_INSERTIONS = 10_000_000;
    // 误判率：0.1%（可调整，越低越耗内存）
    private static final double FPP = 0.001;

    private BloomFilter<String> bloomFilter;

    // 持久化备份：防止进程重启后布隆过滤器丢失导致重复查 Redis
    private final CopyOnWriteArrayList<String> persistedIds = new CopyOnWriteArrayList<>();

    @PostConstruct
    public void init() {
        bloomFilter = BloomFilter.create(
                Funnels.stringFunnel(StandardCharsets.UTF_8),
                EXPECTED_INSERTIONS,
                FPP
        );
    }

    /**
     * 布隆过滤器判断
     *
     * @param id 业务ID
     * @return true  = 可能是重复，需要进一步检查
     *         false = 一定不重复，直接放行
     */
    public boolean mightContain(String id) {
        if (id == null || id.isBlank()) return false;
        return bloomFilter.mightContain(id);
    }

    /**
     * 添加单个ID
     */
    public void add(String id) {
        if (id != null && !id.isBlank()) {
            bloomFilter.put(id);
            persistedIds.add(id);
        }
    }

    /**
     * 批量添加ID
     */
    public void addBatch(List<String> ids) {
        if (ids == null || ids.isEmpty()) return;
        ids.stream()
                .filter(id -> id != null && !id.isBlank())
                .forEach(id -> {
                    bloomFilter.put(id);
                    persistedIds.add(id);
                });
    }

    /**
     * 重建布隆过滤器（从持久化列表恢复）
     */
    public void rebuild() {
        if (persistedIds.isEmpty()) return;

        BloomFilter<String> newFilter = BloomFilter.create(
                Funnels.stringFunnel(StandardCharsets.UTF_8),
                Math.max(persistedIds.size(), EXPECTED_INSERTIONS),
                FPP
        );

        persistedIds.forEach(newFilter::put);
        bloomFilter = newFilter;
    }

    /**
     * 获取已记录ID数量（估算）
     */
    public long getEstimatedCount() {
        return bloomFilter.approximateElementCount();
    }

    /**
     * 清空过滤器（慎用）
     */
    public void clear() {
        bloomFilter = BloomFilter.create(
                Funnels.stringFunnel(StandardCharsets.UTF_8),
                EXPECTED_INSERTIONS,
                FPP
        );
        persistedIds.clear();
    }
}
