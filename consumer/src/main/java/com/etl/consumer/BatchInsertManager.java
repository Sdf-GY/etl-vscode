package com.etl.consumer;

import com.etl.common.config.ETLConfig;
import com.etl.common.model.EnrichedRecord;
import com.etl.common.util.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * 批量插入管理器
 *
 * 职责：
 * 1. 积累数据直到达到 batch size
 * 2. 批量写入目标数据库
 * 3. 写入成功后提交 Kafka offset（at-least-once 语义）
 */
public class BatchInsertManager {
    private static final Logger log = LoggerFactory.getLogger(BatchInsertManager.class);

    private final int batchSize;
    private final List<EnrichedRecord> buffer;
    private final TargetDBWriter writer;
    private final KafkaSubscriber subscriber;
    private final Metrics metrics;

    public BatchInsertManager(ETLConfig config, TargetDBWriter writer,
                               KafkaSubscriber subscriber, Metrics metrics) {
        this.batchSize = config.getBatchSize();
        this.buffer = new ArrayList<>(batchSize);
        this.writer = writer;
        this.subscriber = subscriber;
        this.metrics = metrics;
    }

    /**
     * 添加一条记录到缓冲区
     * 如果缓冲区满了则自动 flush
     */
    public void add(EnrichedRecord record) {
        buffer.add(record);

        if (buffer.size() >= batchSize) {
            flush();
        }
    }

    /**
     * 批量添加记录
     */
    public void addAll(List<EnrichedRecord> records) {
        for (EnrichedRecord record : records) {
            add(record);
        }
    }

    /**
     * 将缓冲区中的数据刷新到数据库
     */
    public void flush() {
        if (buffer.isEmpty()) {
            return;
        }

        int count = buffer.size();
        long startTime = System.currentTimeMillis();

        try {
            // 1. 写入目标数据库
            writer.batchInsert(new ArrayList<>(buffer));
            metrics.add("consumer.written", count);

            // 2. 写入成功 → 提交 Kafka offset（at-least-once）
            subscriber.commitOffset();
            metrics.increment("consumer.commits");

            // 3. 清空缓冲区
            buffer.clear();

            long latency = System.currentTimeMillis() - startTime;
            metrics.add("consumer.latency_ms", latency);

            log.debug("Flush: {} 条, 耗时 {}ms", count, latency);

        } catch (Exception e) {
            log.error("Flush 失败: {} 条数据丢失", count, e);
            metrics.add("consumer.errors", count);
            // 不提交 offset → 下次会重新消费（at-least-once 保障）
        }
    }

    public int getBufferSize() {
        return buffer.size();
    }

    /**
     * 优雅关闭：flush 剩余数据
     */
    public void drainAndClose() {
        log.info("正在 drain 剩余 {} 条数据...", buffer.size());
        flush();
    }
}
