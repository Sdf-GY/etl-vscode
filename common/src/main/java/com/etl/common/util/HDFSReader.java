package com.etl.common.util;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;

/**
 * HDFS 读取工具
 */
public class HDFSReader {
    private static final Logger log = LoggerFactory.getLogger(HDFSReader.class);

    private final String hdfsUri;
    private FileSystem fs;

    public HDFSReader(String hdfsUri) {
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
                log.info("HDFS FileSystem initialized for reading: {}", hdfsUri);
            } else {
                fs = FileSystem.getLocal(conf);
                log.info("Local FileSystem initialized for reading (fallback mode)");
            }
        } catch (Exception e) {
            log.warn("Failed to connect to HDFS, using local filesystem: {}", e.getMessage());
            try {
                fs = FileSystem.getLocal(new Configuration());
            } catch (IOException ex) {
                throw new RuntimeException("Cannot initialize local filesystem", ex);
            }
        }
    }

    /**
     * 读取 Avro 文件，返回所有记录的字节数组列表
     */
    public List<byte[]> readAvroFile(String filePath) throws IOException {
        List<byte[]> records = new ArrayList<>();
        Path path = new Path(filePath);

        if (!fs.exists(path)) {
            log.warn("File not found: {}", filePath);
            return records;
        }

        try (FSDataInputStream in = fs.open(path)) {
            while (in.available() > 0) {
                int length = in.readInt();
                byte[] record = new byte[length];
                in.readFully(record);
                records.add(record);
            }
        }
        log.info("Read {} Avro records from {}", records.size(), filePath);
        return records;
    }

    /**
     * 读取文本文件内容
     */
    public String readTextFile(String filePath) throws IOException {
        Path path = new Path(filePath);
        if (!fs.exists(path)) {
            log.warn("File not found: {}", filePath);
            return "";
        }

        try (FSDataInputStream in = fs.open(path)) {
            byte[] buffer = new byte[(int) fs.getFileStatus(path).getLen()];
            in.readFully(buffer);
            return new String(buffer);
        }
    }

    /**
     * 列出目录下的所有文件
     */
    public List<String> listFiles(String dirPath) throws IOException {
        List<String> files = new ArrayList<>();
        Path path = new Path(dirPath);

        if (!fs.exists(path)) {
            return files;
        }

        for (var fileStatus : fs.listStatus(path)) {
            if (fileStatus.isFile()) {
                files.add(fileStatus.getPath().toString());
            }
        }
        return files;
    }

    /**
     * 检查文件是否存在
     */
    public boolean exists(String filePath) {
        try {
            return fs.exists(new Path(filePath));
        } catch (IOException e) {
            return false;
        }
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
