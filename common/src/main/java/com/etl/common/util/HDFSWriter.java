package com.etl.common.util;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * HDFS 写入工具
 * 支持将 Avro 数据写入 HDFS（或本地文件回退模式）
 */
public class HDFSWriter {
    private static final Logger log = LoggerFactory.getLogger(HDFSWriter.class);

    private final String hdfsUri;
    private FileSystem fs;

    public HDFSWriter(String hdfsUri) {
        this.hdfsUri = hdfsUri;
        initFileSystem();
    }

    private void initFileSystem() {
        try {
            Configuration conf = new Configuration();
            conf.set("fs.defaultFS", hdfsUri);
            conf.set("dfs.replication", "1");

            if (hdfsUri.startsWith("hdfs://")) {
                fs = FileSystem.get(URI.create(hdfsUri), conf, "root");
                log.info("HDFS FileSystem initialized: {}", hdfsUri);
            } else {
                // 本地文件回退模式
                fs = FileSystem.getLocal(conf);
                log.info("Local FileSystem initialized (fallback mode)");
            }
        } catch (Exception e) {
            log.warn("Failed to connect to HDFS, using local filesystem: {}", e.getMessage());
            try {
                fs = FileSystem.getLocal(new Configuration());
            } catch (IOException ex) {
                throw new RuntimeException("Cannot initialize even local filesystem", ex);
            }
        }
    }

    /**
     * 写入 Avro 数据文件到 HDFS
     * @param filePath 文件路径
     * @param records Avro 序列化后的字节列表
     */
    public void writeAvroFile(String filePath, List<byte[]> records) throws IOException {
        Path path = new Path(filePath);
        ensureParentDirectory(path);

        try (FSDataOutputStream out = fs.create(path, true)) {
            for (byte[] record : records) {
                // 写入长度前缀 + 数据
                out.writeInt(record.length);
                out.write(record);
            }
            out.hsync();  // 确保数据持久化
        }
        log.info("Written {} Avro records to {}", records.size(), filePath);
    }

    /**
     * 写入文本内容到 HDFS
     */
    public void writeTextFile(String filePath, String content) throws IOException {
        Path path = new Path(filePath);
        ensureParentDirectory(path);

        try (FSDataOutputStream out = fs.create(path, true)) {
            out.write(content.getBytes(StandardCharsets.UTF_8));
            out.hsync();
        }
        log.info("Written text to {}", filePath);
    }

    /**
     * 追加 Avro 记录到文件
     */
    public void appendAvroRecords(String filePath, List<byte[]> records) throws IOException {
        Path path = new Path(filePath);
        ensureParentDirectory(path);

        try (FSDataOutputStream out = fs.append(path)) {
            for (byte[] record : records) {
                out.writeInt(record.length);
                out.write(record);
            }
            out.hsync();
        } catch (IOException e) {
            // 文件可能不存在，创建新文件
            writeAvroFile(filePath, records);
        }
    }

    /**
     * 确保父目录存在
     */
    private void ensureParentDirectory(Path path) throws IOException {
        Path parent = path.getParent();
        if (parent != null && !fs.exists(parent)) {
            fs.mkdirs(parent);
            log.debug("Created directory: {}", parent);
        }
    }

    /**
     * 创建日期分区目录
     */
    public String createPartitionPath(String basePath) {
        // 返回类似 /etl/data/2026-07-17/ 的路径
        java.time.LocalDate today = java.time.LocalDate.now();
        return basePath + "/" + today.toString() + "/";
    }

    public void close() {
        try {
            if (fs != null) {
                fs.close();
            }
        } catch (IOException e) {
            log.warn("Error closing HDFS filesystem", e);
        }
    }
}
