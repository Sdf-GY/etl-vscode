package com.etl.producer;

import com.etl.common.config.ETLConfig;
import com.etl.common.model.UserBehavior;
import com.etl.common.serde.AvroSerde;
import com.etl.common.util.Metrics;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Properties;

/**
 * Kafka 发布器
 * 将 UserBehavior 数据以 Avro 格式推送到 Kafka
 */
public class KafkaPublisher {
    private static final Logger log = LoggerFactory.getLogger(KafkaPublisher.class);

    private final String topic;
    private final KafkaProducer<String, byte[]> producer;
    private final Metrics metrics;

    public KafkaPublisher(ETLConfig config, Metrics metrics) {
        this.topic = config.getRawTopic();
        this.metrics = metrics;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getKafkaBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);

        this.producer = new KafkaProducer<>(props);
        log.info("Kafka Publisher 已连接: {} -> topic: {}", config.getKafkaBootstrapServers(), topic);
    }

    /**
     * 批量发布数据
     */
    public void publish(List<UserBehavior> records) {
        log.info("开始推送 {} 条记录到 Kafka topic: {}", records.size(), topic);
        long startTime = System.currentTimeMillis();

        for (UserBehavior record : records) {
            byte[] avroBytes = AvroSerde.serializeUserBehavior(record);

            ProducerRecord<String, byte[]> kafkaRecord = new ProducerRecord<>(
                topic,
                record.getUserId(),   // key: userId 用于分区
                avroBytes
            );

            producer.send(kafkaRecord, new Callback() {
                @Override
                public void onCompletion(RecordMetadata metadata, Exception exception) {
                    if (exception != null) {
                        log.error("发送失败: userId={}, error={}", record.getUserId(), exception.getMessage());
                        metrics.increment("producer.errors");
                    } else {
                        metrics.increment("producer.success");
                        // 每 500 条打印一次详情
                        long count = metrics.get("producer.success");
                        if (count % 500 == 0) {
                            log.info("[partition={}, offset={}] userId={}, behavior={}",
                                metadata.partition(), metadata.offset(),
                                record.getUserId(), record.getBehavior());
                        }
                    }
                }
            });
        }

        producer.flush();

        long elapsed = System.currentTimeMillis() - startTime;
        double rate = records.size() / (elapsed / 1000.0);
        metrics.add("producer.records", records.size());
        log.info("推送完成: {} 条, 耗时 {}ms, 吞吐量 {:.0f} 条/秒", records.size(), elapsed, rate);
    }

    /**
     * 发送单条数据（流式模式）
     */
    public void publishOne(UserBehavior record) {
        byte[] avroBytes = AvroSerde.serializeUserBehavior(record);
        ProducerRecord<String, byte[]> kafkaRecord = new ProducerRecord<>(
            topic, record.getUserId(), avroBytes
        );
        producer.send(kafkaRecord, (metadata, exception) -> {
            if (exception != null) {
                metrics.increment("producer.errors");
            } else {
                metrics.increment("producer.success");
            }
        });
    }

    public void close() {
        producer.close();
        log.info("Kafka Publisher 已关闭");
    }
}
