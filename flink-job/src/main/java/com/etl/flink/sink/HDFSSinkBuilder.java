package com.etl.flink.sink;

import com.etl.common.config.ETLConfig;
import org.apache.flink.api.common.serialization.Encoder;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.DateTimeBucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/**
 * HDFS Sink 构建器
 * 将处理后的数据写入 HDFS 作为数据湖存储层
 *
 * 使用 Flink 的 StreamingFileSink：
 * - 按日期分区: /etl/data/2026-07-17/
 * - 在 Checkpoint 时滚动文件（原子性提交）
 */
public class HDFSSinkBuilder {
    private static final Logger log = LoggerFactory.getLogger(HDFSSinkBuilder.class);

    /**
     * 创建 HDFS FileSink
     */
    public static FileSink<byte[]> createSink(ETLConfig config, String basePath) {
        OutputFileConfig outputFileConfig = OutputFileConfig.builder()
                .withPartPrefix("etl-data")
                .withPartSuffix(".avro")
                .build();

        return FileSink.<byte[]>forRowFormat(
                        new Path(basePath),
                        new ByteEncoder())
                .withOutputFileConfig(outputFileConfig)
                .withBucketAssigner(new DateTimeBucketAssigner<>("yyyy-MM-dd"))
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .build();
    }

    /**
     * 字节编码器 - 直接将 byte[] 写入文件
     */
    public static class ByteEncoder implements Encoder<byte[]> {
        @Override
        public void encode(byte[] element, OutputStream stream) throws IOException {
            // 写入长度前缀 + 数据
            byte[] length = String.format("%010d", element.length).getBytes(StandardCharsets.UTF_8);
            stream.write(length);
            stream.write(element);
        }
    }
}
