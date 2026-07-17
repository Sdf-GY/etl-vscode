package com.etl.flink.source;

import com.etl.common.config.ETLConfig;
import com.etl.common.model.UserBehavior;
import com.etl.common.serde.AvroSerde;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Kafka Source 构建器
 * 创建 Flink KafkaSource，从 raw-user-behavior topic 消费 Avro 数据
 */
public class KafkaSourceBuilder {
    private static final Logger log = LoggerFactory.getLogger(KafkaSourceBuilder.class);

    /**
     * 创建流式 Kafka Source（从 latest offset 开始）
     */
    public static KafkaSource<UserBehavior> createUserBehaviorSource(ETLConfig config) {
        return KafkaSource.<UserBehavior>builder()
                .setBootstrapServers(config.getKafkaBootstrapServers())
                .setTopics(config.getRawTopic())
                .setGroupId("flink-etl-streaming-group")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setDeserializer(new UserBehaviorAvroDeserializer())
                .build();
    }

    /**
     * 创建批量 Kafka Source（从 earliest offset 开始）
     */
    public static KafkaSource<UserBehavior> createBatchSource(ETLConfig config) {
        return KafkaSource.<UserBehavior>builder()
                .setBootstrapServers(config.getKafkaBootstrapServers())
                .setTopics(config.getRawTopic())
                .setGroupId("flink-etl-batch-group")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setBounded(OffsetsInitializer.latest())
                .setDeserializer(new UserBehaviorAvroDeserializer())
                .build();
    }

    /**
     * Flink Kafka Avro 反序列化器
     * 实现 KafkaRecordDeserializationSchema 接口，将 Kafka 中的 Avro 字节反序列化为 UserBehavior
     */
    public static class UserBehaviorAvroDeserializer implements KafkaRecordDeserializationSchema<UserBehavior> {

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<UserBehavior> out) throws IOException {
            try {
                if (record.value() != null && record.value().length > 0) {
                    UserBehavior ub = AvroSerde.deserializeUserBehavior(record.value());
                    if (ub != null) {
                        out.collect(ub);
                    }
                }
            } catch (Exception e) {
                log.error("Failed to deserialize UserBehavior from Kafka, offset={}", record.offset(), e);
            }
        }

        @Override
        public TypeInformation<UserBehavior> getProducedType() {
            return TypeInformation.of(UserBehavior.class);
        }
    }
}
