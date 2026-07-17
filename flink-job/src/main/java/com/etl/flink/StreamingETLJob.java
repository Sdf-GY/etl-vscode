package com.etl.flink;

import com.etl.common.config.ETLConfig;
import com.etl.common.model.EnrichedRecord;
import com.etl.common.model.UserBehavior;
import com.etl.common.serde.AvroSerde;
import com.etl.flink.sink.HDFSSinkBuilder;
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
 * 流式 ETL Job
 *
 * Pipeline:
 *   Kafka Source (raw-user-behavior)
 *     -> Avro 反序列化
 *       -> 数据校验 (ValidationMapFunction)
 *         -> 数据增强 (EnrichmentMapFunction)
 *           -> 去重 (DedupKeyedProcessFunction)
 *             -> Kafka Sink (processed-user-behavior)
 *               + HDFS Sink (数据湖)
 */
public class StreamingETLJob {
    private static final Logger log = LoggerFactory.getLogger(StreamingETLJob.class);

    public static void execute(StreamExecutionEnvironment env, ETLConfig config) throws Exception {

        // ==================== Source ====================
        DataStream<UserBehavior> rawStream = env
            .fromSource(
                KafkaSourceBuilder.createUserBehaviorSource(config),
                org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(),
                "Kafka-Source: raw-user-behavior"
            )
            .uid("kafka-source")
            .name("Kafka Source");

        // ==================== Transform ====================

        // 第1步：数据校验 - 过滤无效记录
        DataStream<UserBehavior> validatedStream = rawStream
            .filter(r -> r != null)
            .map(new ValidationMapFunction())
            .name("validate")
            .uid("validate-uid");

        // 第2步：数据增强 - 添加衍生字段
        DataStream<EnrichedRecord> enrichedStream = validatedStream
            .keyBy(UserBehavior::getUserId)
            .map(new EnrichmentMapFunction())
            .name("enrich")
            .uid("enrich-uid");

        // 第3步：去重 - 基于 KeyedState 的窗口去重
        DataStream<EnrichedRecord> dedupedStream = enrichedStream
            .keyBy(EnrichedRecord::getUserId)
            .process(new DedupKeyedProcessFunction())
            .name("deduplicate")
            .uid("dedup-uid");

        // ==================== Sink ====================

        // Sink 1: 写回 Kafka
        dedupedStream
            .map(record -> AvroSerde.serializeEnrichedRecord(record))
            .sinkTo(KafkaSinkBuilder.createEnrichedSink(config))
            .name("kafka-sink")
            .uid("kafka-sink-uid");

        // Sink 2: 写入 HDFS（数据湖）
        String hdfsOutputPath = config.getHdfsUri() + config.getHdfsDataPath() + "/";
        dedupedStream
            .map(record -> AvroSerde.serializeEnrichedRecord(record))
            .sinkTo(HDFSSinkBuilder.createSink(config, hdfsOutputPath))
            .name("hdfs-sink")
            .uid("hdfs-sink-uid");

        log.info("Streaming ETL Job 已构建");
        log.info("Pipeline: Kafka(raw) -> Validate -> Enrich -> Dedup -> Kafka(processed) + HDFS");

        env.execute("ETL Pipeline - Streaming Mode");
    }
}
