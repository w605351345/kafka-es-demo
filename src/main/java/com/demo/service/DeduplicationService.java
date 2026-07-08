package com.demo.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Redis 精确去重服务
 * 使用 SETNX + EXPIRE 原子操作，高并发下安全可靠
 */
@Service
public class DeduplicationService {

    private static final String KEY_PREFIX = "dedup:es:";
    private static final long DEFAULT_EXPIRE_SECONDS = 86400; // 24小时过期

    @Autowired
    private StringRedisTemplate redisTemplate;

    /**
     * 检查单个 ID 是否重复，并原子标记
     *
     * @param id  业务唯一ID
     * @return true = 新数据，需要写入；false = 重复数据，跳过
     */
    public boolean checkAndMark(String id) {
        if (id == null || id.isBlank()) return true;

        Boolean isNew = redisTemplate.opsForValue().setIfAbsent(
                KEY_PREFIX + id,
                "1",
                Duration.ofSeconds(DEFAULT_EXPIRE_SECONDS)
        );
        return Boolean.TRUE.equals(isNew);
    }

    /**
     * 批量检查去重（高吞吐优化 - Pipeline 批量请求）
     *
     * @param ids ID列表
     * @return 不重复的ID集合
     */
    public Set<String> filterDuplicates(List<String> ids) {
        if (ids == null || ids.isEmpty()) return Set.of();

        // 过滤空值
        List<String> validIds = ids.stream()
                .filter(id -> id != null && !id.isBlank())
                .toList();

        if (validIds.isEmpty()) return Set.of();

        // Redis Pipeline：一次网络往返，批量N次操作
        List<Object> responses = redisTemplate.executePipelined((connection) -> {
            for (String id : validIds) {
                connection.stringCommands().setEx(
                        (KEY_PREFIX + id).getBytes(),
                        DEFAULT_EXPIRE_SECONDS,
                        "1".getBytes()
                );
            }
            return null;
        });

        Set<String> newIds = new HashSet<>();
        for (int i = 0; i < validIds.size(); i++) {
            // setEx 返回 true 表示设置成功（之前不存在），即新数据
            Boolean result = (Boolean) responses.get(i);
            if (Boolean.TRUE.equals(result)) {
                newIds.add(validIds.get(i));
            }
        }
        return newIds;
    }

    /**
     * 仅检查是否存在（不标记）
     */
    public boolean exists(String id) {
        if (id == null || id.isBlank()) return false;
        return Boolean.TRUE.equals(
                redisTemplate.hasKey(KEY_PREFIX + id)
        );
    }

    /**
     * 批量检查是否存在（不标记）
     */
    public Set<String> findExisting(List<String> ids) {
        if (ids == null || ids.isEmpty()) return Set.of();

        List<String> validIds = ids.stream()
                .filter(id -> id != null && !id.isBlank())
                .toList();

        Set<String> existing = new HashSet<>();
        for (String id : validIds) {
            if (Boolean.TRUE.equals(redisTemplate.hasKey(KEY_PREFIX + id))) {
                existing.add(id);
            }
        }
        return existing;
    }

    /**
     * 删除去重标记（用于测试或数据回溯）
     */
    public void remove(String id) {
        if (id != null && !id.isBlank()) {
            redisTemplate.delete(KEY_PREFIX + id);
        }
    }

    /**
     * 批量删除
     */
    public void removeBatch(List<String> ids) {
        if (ids == null || ids.isEmpty()) return;
        List<String> keys = ids.stream()
                .filter(id -> id != null && !id.isBlank())
                .map(id -> KEY_PREFIX + id)
                .toList();
        redisTemplate.delete(keys);
    }
}
