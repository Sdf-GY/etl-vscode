package com.etl.flink.transform;

import com.etl.common.model.EnrichedRecord;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 基于 KeyedState 的去重函数
 *
 * 对于同一个 userId，在 60 秒内如果出现相同的 recordHash，则视为重复并丢弃。
 * 使用 Flink 的 ValueState 存储每 key 的上次记录哈希。
 */
public class DedupKeyedProcessFunction extends KeyedProcessFunction<String, EnrichedRecord, EnrichedRecord> {
    private static final Logger log = LoggerFactory.getLogger(DedupKeyedProcessFunction.class);

    private static final long DEDUP_WINDOW_MS = 60_000; // 60秒去重窗口

    // 状态：存储上次处理的哈希值
    private transient ValueState<String> lastHashState;
    // 状态：存储上次处理的时间
    private transient ValueState<Long> lastTimeState;

    private transient Counter dedupCounter;
    private transient Counter passCounter;

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<String> hashDesc =
                new ValueStateDescriptor<>("lastHash", String.class);
        lastHashState = getRuntimeContext().getState(hashDesc);

        ValueStateDescriptor<Long> timeDesc =
                new ValueStateDescriptor<>("lastTime", Long.class);
        lastTimeState = getRuntimeContext().getState(timeDesc);

        dedupCounter = getRuntimeContext().getMetricGroup().counter("deduplicated");
        passCounter = getRuntimeContext().getMetricGroup().counter("passed");
    }

    @Override
    public void processElement(EnrichedRecord record,
                                KeyedProcessFunction<String, EnrichedRecord, EnrichedRecord>.Context ctx,
                                Collector<EnrichedRecord> out) throws Exception {

        String currentHash = record.getRecordHash();
        String lastHash = lastHashState.value();
        Long lastTime = lastTimeState.value();

        if (lastHash != null && lastTime != null) {
            long timeSinceLastRecord = System.currentTimeMillis() - lastTime;

            // 如果在去重窗口内且哈希相同 → 丢弃
            if (currentHash.equals(lastHash) && timeSinceLastRecord < DEDUP_WINDOW_MS) {
                dedupCounter.inc();
                log.debug("去重丢弃: userId={}, hash={}", record.getUserId(), currentHash);
                return;
            }
        }

        // 通过：更新状态并输出
        lastHashState.update(currentHash);
        lastTimeState.update(System.currentTimeMillis());
        passCounter.inc();
        out.collect(record);
    }
}
