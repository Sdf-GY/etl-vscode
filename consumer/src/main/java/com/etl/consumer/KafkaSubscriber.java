package com.etl.consumer;

import com.etl.common.config.ETLConfig;
import com.etl.common.model.EnrichedRecord;
import com.etl.common.serde.AvroSerde;
import com.etl.common.util.Metrics;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * Kafka 订阅器
 * 从 processed-user-behavior topic 消费增强后的数据
 */
public class KafkaSubscriber {
    private static final Logger log = LoggerFactory.getLogger(KafkaSubscriber.class);

    private final KafkaConsumer<String, byte[]> consumer;
    private final String topic;

    public KafkaSubscriber(ETLConfig config) {
        this.topic = config.getProcessedTopic();

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getKafkaBootstrapServers());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "etl-consumer-group");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");  // 手动提交
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);

        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(List.of(topic));

        log.info("Kafka Subscriber 已订阅: {}, group: etl-consumer-group", topic);
    }

    /**
     * 拉取一批数据
     */
    public List<EnrichedRecord> poll() {
        ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(500));
        List<EnrichedRecord> result = new ArrayList<>();

        for (ConsumerRecord<String, byte[]> record : records) {
            try {
                EnrichedRecord er = AvroSerde.deserializeEnrichedRecord(record.value());
                // 记录来源信息
                er.setSourceTopic(record.topic());
                er.setSourcePartition(record.partition());
                er.setSourceOffset(record.offset());
                result.add(er);
            } catch (Exception e) {
                log.error("反序列化失败: topic={}, partition={}, offset={}",
                    record.topic(), record.partition(), record.offset(), e);
            }
        }

        return result;
    }

    /**
     * 提交 Offset（写入目标库成功后调用）
     */
    public void commitOffset() {
        consumer.commitSync();
    }

    /**
     * 获取当前消费的 Topic
     */
    public String getTopic() {
        return topic;
    }

    public void close() {
        consumer.close();
        log.info("Kafka Subscriber 已关闭");
    }
}
