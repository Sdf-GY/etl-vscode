package com.etl.flink;

import com.etl.common.config.ETLConfig;
import com.etl.common.model.EnrichedRecord;
import com.etl.common.model.UserBehavior;
import com.etl.common.serde.AvroSerde;
import com.etl.flink.sink.KafkaSinkBuilder;
import com.etl.flink.source.KafkaSourceBuilder;
import com.etl.flink.transform.DedupKeyedProcessFunction;
import com.etl.flink.transform.EnrichmentMapFunction;
import com.etl.flink.transform.ValidationMapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 批量 ETL Job
 *
 * 与流式 Pipeline 相同，但使用 BATCH 执行模式
 * 一次性读取 Kafka 中所有历史数据并处理
 */
public class BatchETLJob {
    private static final Logger log = LoggerFactory.getLogger(BatchETLJob.class);

    public static void execute(StreamExecutionEnvironment env, ETLConfig config) throws Exception {

        // ==================== Source（从 earliest 读取） ====================
        DataStream<UserBehavior> rawStream = env
            .fromSource(
                KafkaSourceBuilder.createBatchSource(config),
                org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(),
                "Kafka-Source-Batch: raw-user-behavior"
            )
            .uid("kafka-source-batch")
            .name("Kafka Source (Batch)");

        // ==================== Transform ====================
        DataStream<UserBehavior> validatedStream = rawStream
            .filter(r -> r != null)
            .map(new ValidationMapFunction())
            .name("validate-batch")
            .uid("validate-batch-uid");

        DataStream<EnrichedRecord> enrichedStream = validatedStream
            .keyBy(UserBehavior::getUserId)
            .map(new EnrichmentMapFunction())
            .name("enrich-batch")
            .uid("enrich-batch-uid");

        DataStream<EnrichedRecord> dedupedStream = enrichedStream
            .keyBy(EnrichedRecord::getUserId)
            .process(new DedupKeyedProcessFunction())
            .name("dedup-batch")
            .uid("dedup-batch-uid");

        // ==================== Sink ====================
        dedupedStream
            .map(record -> AvroSerde.serializeEnrichedRecord(record))
            .sinkTo(KafkaSinkBuilder.createEnrichedSink(config))
            .name("kafka-sink-batch")
            .uid("kafka-sink-batch-uid");

        log.info("Batch ETL Job 已构建");
        log.info("Pipeline: Kafka(from-earliest) -> Validate -> Enrich -> Dedup -> Kafka(processed)");

        env.execute("ETL Pipeline - Batch Mode");
    }
}
