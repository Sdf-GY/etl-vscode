package com.etl.consumer;

import com.etl.common.config.ETLConfig;
import com.etl.common.model.EnrichedRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.List;

/**
 * 目标数据库写入器
 * 将增强后的数据批量写入 H2 数据库
 */
public class TargetDBWriter {
    private static final Logger log = LoggerFactory.getLogger(TargetDBWriter.class);

    private static final String CREATE_TABLE_SQL = """
        CREATE TABLE IF NOT EXISTS enriched_user_behaviors (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            user_id VARCHAR(50),
            item_id VARCHAR(50),
            category VARCHAR(50),
            behavior VARCHAR(20),
            timestamp BIGINT,
            session_id VARCHAR(50),
            device_type VARCHAR(20),
            ip_address VARCHAR(20),
            behavior_value INT,
            is_weekend BOOLEAN,
            region VARCHAR(20),
            processed_at BIGINT,
            record_hash VARCHAR(32),
            source_topic VARCHAR(50),
            source_partition INT,
            source_offset BIGINT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """;

    private static final String INSERT_SQL = """
        INSERT INTO enriched_user_behaviors
        (user_id, item_id, category, behavior, timestamp, session_id,
         device_type, ip_address, behavior_value, is_weekend, region,
         processed_at, record_hash, source_topic, source_partition, source_offset)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

    private final Connection connection;
    private final PreparedStatement insertStmt;

    public TargetDBWriter(ETLConfig config) {
        try {
            // H2 内嵌数据库
            this.connection = DriverManager.getConnection(
                config.getTargetDbUrl(), "sa", "");
            connection.setAutoCommit(false);

            // 创建表
            try (Statement stmt = connection.createStatement()) {
                stmt.execute(CREATE_TABLE_SQL);
            }
            log.info("目标表已就绪: enriched_user_behaviors");

            // 预编译 INSERT 语句
            this.insertStmt = connection.prepareStatement(INSERT_SQL);

        } catch (SQLException e) {
            log.error("数据库初始化失败", e);
            throw new RuntimeException("Failed to initialize target database", e);
        }
    }

    /**
     * 批量插入记录
     */
    public void batchInsert(List<EnrichedRecord> records) {
        try {
            for (EnrichedRecord er : records) {
                insertStmt.setString(1, er.getUserId());
                insertStmt.setString(2, er.getItemId());
                insertStmt.setString(3, er.getCategory());
                insertStmt.setString(4, er.getBehavior());
                insertStmt.setLong(5, er.getTimestamp());
                insertStmt.setString(6, er.getSessionId());
                insertStmt.setString(7, er.getDeviceType());
                insertStmt.setString(8, er.getIpAddress());
                insertStmt.setInt(9, er.getBehaviorValue());
                insertStmt.setBoolean(10, er.isWeekend());
                insertStmt.setString(11, er.getRegion());
                insertStmt.setLong(12, er.getProcessedAt());
                insertStmt.setString(13, er.getRecordHash());
                insertStmt.setString(14, er.getSourceTopic());
                insertStmt.setInt(15, er.getSourcePartition());
                insertStmt.setLong(16, er.getSourceOffset());

                insertStmt.addBatch();
            }

            int[] results = insertStmt.executeBatch();
            connection.commit();

            int totalAffected = 0;
            for (int r : results) totalAffected += r;

            log.debug("批量写入: {} 条, 影响 {} 行", records.size(), totalAffected);

        } catch (SQLException e) {
            log.error("批量写入失败, 回滚中...", e);
            try {
                connection.rollback();
            } catch (SQLException ex) {
                log.error("回滚也失败了", ex);
            }
            throw new RuntimeException("Batch insert failed", e);
        }
    }

    /**
     * 查询统计信息
     */
    public long countRecords() {
        try (Statement stmt = connection.createStatement()) {
            ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM enriched_user_behaviors");
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            return -1;
        }
    }

    public void close() {
        try {
            if (insertStmt != null) insertStmt.close();
            if (connection != null) connection.close();
        } catch (SQLException e) {
            log.warn("关闭数据库连接时出错", e);
        }
        log.info("TargetDBWriter 已关闭");
    }
}
