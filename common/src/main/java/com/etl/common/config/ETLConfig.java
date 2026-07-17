package com.etl.common.config;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * ETL 统一配置类
 * 从 application.properties 读取所有配置项
 */
public class ETLConfig {
    private final Properties props = new Properties();

    // Kafka 配置
    private String kafkaBootstrapServers = "localhost:9092";
    private String rawTopic = "raw-user-behavior";
    private String processedTopic = "processed-user-behavior";

    // HDFS 配置
    private String hdfsUri = "hdfs://localhost:9000";
    private String hdfsDataPath = "/etl/data";
    private String hdfsCheckpointPath = "/etl/checkpoints";

    // Flink 配置
    private int parallelism = 2;
    private long checkpointIntervalMs = 10000;

    // 源数据库配置
    private String sourceDbUrl = "jdbc:h2:mem:etl_source;DB_CLOSE_DELAY=-1";

    // 目标数据库配置
    private String targetDbUrl = "jdbc:h2:mem:etl_target;DB_CLOSE_DELAY=-1";

    // 批量处理
    private int batchSize = 500;
    private int producerCount = 5000;

    public ETLConfig() {
        // 加载默认配置
        try (InputStream is = ETLConfig.class.getClassLoader()
                .getResourceAsStream("application.properties")) {
            if (is != null) {
                props.load(is);
            }
        } catch (IOException e) {
            // 使用默认值
        }
        load();
    }

    private void load() {
        kafkaBootstrapServers = getProperty("kafka.bootstrap.servers", kafkaBootstrapServers);
        rawTopic = getProperty("kafka.raw.topic", rawTopic);
        processedTopic = getProperty("kafka.processed.topic", processedTopic);
        hdfsUri = getProperty("hdfs.uri", hdfsUri);
        hdfsDataPath = getProperty("hdfs.data.path", hdfsDataPath);
        hdfsCheckpointPath = getProperty("hdfs.checkpoint.path", hdfsCheckpointPath);
        parallelism = getIntProperty("flink.parallelism", parallelism);
        checkpointIntervalMs = getLongProperty("flink.checkpoint.interval.ms", checkpointIntervalMs);
        sourceDbUrl = getProperty("source.db.url", sourceDbUrl);
        targetDbUrl = getProperty("target.db.url", targetDbUrl);
        batchSize = getIntProperty("batch.size", batchSize);
        producerCount = getIntProperty("producer.count", producerCount);
    }

    private String getProperty(String key, String defaultValue) {
        return props.getProperty(key, defaultValue);
    }

    private int getIntProperty(String key, int defaultValue) {
        String val = props.getProperty(key);
        return val != null ? Integer.parseInt(val) : defaultValue;
    }

    private long getLongProperty(String key, long defaultValue) {
        String val = props.getProperty(key);
        return val != null ? Long.parseLong(val) : defaultValue;
    }

    // === Getters ===
    public String getKafkaBootstrapServers() { return kafkaBootstrapServers; }
    public String getRawTopic() { return rawTopic; }
    public String getProcessedTopic() { return processedTopic; }
    public String getHdfsUri() { return hdfsUri; }
    public String getHdfsDataPath() { return hdfsDataPath; }
    public String getHdfsCheckpointPath() { return hdfsCheckpointPath; }
    public int getParallelism() { return parallelism; }
    public long getCheckpointIntervalMs() { return checkpointIntervalMs; }
    public String getSourceDbUrl() { return sourceDbUrl; }
    public String getTargetDbUrl() { return targetDbUrl; }
    public int getBatchSize() { return batchSize; }
    public int getProducerCount() { return producerCount; }
}
