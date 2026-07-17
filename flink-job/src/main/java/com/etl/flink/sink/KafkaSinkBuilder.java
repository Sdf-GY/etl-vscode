package com.etl.flink.sink;

import com.etl.common.config.ETLConfig;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Kafka Sink 构建器
 * 将处理后的数据写回 Kafka 的 processed-user-behavior topic
 */
public class KafkaSinkBuilder {
    private static final Logger log = LoggerFactory.getLogger(KafkaSinkBuilder.class);

    /**
     * 创建用于处理后的数据的 Kafka Sink（发送 byte[] 类型的 Avro 数据）
     */
    public static KafkaSink<byte[]> createEnrichedSink(ETLConfig config) {
        Properties props = new Properties();
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "16384");

        return KafkaSink.<byte[]>builder()
                .setBootstrapServers(config.getKafkaBootstrapServers())
                .setRecordSerializer(
                    (KafkaRecordSerializationSchema<byte[]>) (element, context, timestamp) -> {
                        return new org.apache.kafka.clients.producer.ProducerRecord<>(
                            config.getProcessedTopic(),
                            null,
                            timestamp,
                            null,
                            element
                        );
                    }
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setKafkaProducerConfig(props)
                .build();
    }

    /**
     * 创建通用 byte[] 类型的 Kafka Sink
     */
    public static KafkaSink<byte[]> createByteArraySink(ETLConfig config, String topic) {
        return KafkaSink.<byte[]>builder()
                .setBootstrapServers(config.getKafkaBootstrapServers())
                .setRecordSerializer(
                    (element, context, timestamp) -> {
                        return new org.apache.kafka.clients.producer.ProducerRecord<>(
                            topic,
                            null,           // key
                            System.currentTimeMillis(),
                            null,           // key bytes
                            element         // value bytes
                        );
                    }
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}
