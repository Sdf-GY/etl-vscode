package com.etl.common.util;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 简易性能指标追踪器
 * 线程安全的计数器，用于追踪 ETL 各阶段的吞吐量
 */
public class Metrics {
    private final ConcurrentHashMap<String, AtomicLong> counters = new ConcurrentHashMap<>();
    private final long startTime;

    public Metrics() {
        this.startTime = System.currentTimeMillis();
    }

    /**
     * 增加计数器
     */
    public void increment(String name) {
        counters.computeIfAbsent(name, k -> new AtomicLong(0)).incrementAndGet();
    }

    /**
     * 增加计数器（指定数量）
     */
    public void add(String name, long delta) {
        counters.computeIfAbsent(name, k -> new AtomicLong(0)).addAndGet(delta);
    }

    /**
     * 获取计数器值
     */
    public long get(String name) {
        AtomicLong counter = counters.get(name);
        return counter != null ? counter.get() : 0;
    }

    /**
     * 获取所有计数器的快照
     */
    public Map<String, Long> snapshot() {
        ConcurrentHashMap<String, Long> snapshot = new ConcurrentHashMap<>();
        counters.forEach((k, v) -> snapshot.put(k, v.get()));
        return snapshot;
    }

    /**
     * 获取从创建到现在的运行秒数
     */
    public double elapsedSeconds() {
        return (System.currentTimeMillis() - startTime) / 1000.0;
    }

    /**
     * 计算每秒吞吐量
     */
    public double throughput(String counterName) {
        long count = get(counterName);
        double seconds = elapsedSeconds();
        return seconds > 0 ? count / seconds : 0;
    }

    /**
     * 重置所有计数器
     */
    public void reset() {
        counters.clear();
    }

    /**
     * 获取运行统计摘要
     */
    public String summary() {
        StringBuilder sb = new StringBuilder();
        sb.append(String.format("Running time: %.1fs | ", elapsedSeconds()));

        counters.forEach((k, v) -> {
            double rate = throughput(k);
            sb.append(String.format("%s=%d (%.0f/s) | ", k, v.get(), rate));
        });

        return sb.toString();
    }
}
