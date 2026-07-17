package com.etl.flink.transform;

import com.etl.common.model.EnrichedRecord;
import com.etl.common.model.UserBehavior;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.HexFormat;

/**
 * 数据增强函数
 *
 * 为每条记录添加衍生字段:
 * - behaviorValue: 行为价值评分
 * - isWeekend: 是否周末
 * - region: 根据 IP 推导地区
 * - recordHash: SHA-256 哈希（去重用）
 * - processedAt: 处理时间戳
 */
public class EnrichmentMapFunction extends RichMapFunction<UserBehavior, EnrichedRecord> {
    private static final Logger log = LoggerFactory.getLogger(EnrichmentMapFunction.class);

    private transient Counter enrichedCounter;

    @Override
    public void open(Configuration parameters) {
        enrichedCounter = getRuntimeContext()
                .getMetricGroup()
                .counter("enriched_records");
    }

    @Override
    public EnrichedRecord map(UserBehavior ub) {
        EnrichedRecord er = new EnrichedRecord();

        // === 复制原始字段 ===
        er.setUserId(ub.getUserId());
        er.setItemId(ub.getItemId());
        er.setCategory(ub.getCategory());
        er.setBehavior(ub.getBehavior());
        er.setTimestamp(ub.getTimestamp());
        er.setSessionId(ub.getSessionId());
        er.setDeviceType(ub.getDeviceType());
        er.setIpAddress(ub.getIpAddress());

        // === 增强字段 ===

        // 1. 行为价值: view=1, click=3, add_cart=5, purchase=10
        er.setBehaviorValue(mapBehaviorValue(ub.getBehavior()));

        // 2. 是否周末
        er.setWeekend(isWeekend(ub.getTimestamp()));

        // 3. 根据 IP 推导地区
        er.setRegion(lookupRegion(ub.getIpAddress()));

        // 4. 处理时间戳
        er.setProcessedAt(System.currentTimeMillis());

        // 5. 记录哈希 (userId + itemId + timestamp + behavior 的组合哈希)
        er.setRecordHash(computeHash(ub));

        enrichedCounter.inc();
        return er;
    }

    /**
     * 行为价值映射
     */
    private int mapBehaviorValue(String behavior) {
        return switch (behavior) {
            case "purchase" -> 10;
            case "add_cart" -> 5;
            case "click" -> 3;
            case "view" -> 1;
            default -> 0;
        };
    }

    /**
     * 判断时间戳是否在周末
     */
    private boolean isWeekend(long timestampMs) {
        Instant instant = Instant.ofEpochMilli(timestampMs);
        ZonedDateTime zdt = instant.atZone(ZoneId.of("Asia/Shanghai"));
        int dayOfWeek = zdt.getDayOfWeek().getValue();
        return dayOfWeek == 6 || dayOfWeek == 7; // 周六或周日
    }

    /**
     * 根据 IP 前缀推导地区（模拟 GeoIP 查找）
     */
    private String lookupRegion(String ip) {
        if (ip == null) return "Unknown";

        if (ip.startsWith("192.168.")) return "内网";
        if (ip.startsWith("10.")) return "VPN";
        if (ip.startsWith("100.50.")) return "北京";
        if (ip.startsWith("100.51.")) return "上海";
        if (ip.startsWith("200.30.")) return "广州";
        if (ip.startsWith("200.31.")) return "深圳";
        if (ip.startsWith("172.16.")) return "杭州";

        return "其他";
    }

    /**
     * 计算记录哈希 (SHA-256)
     */
    private String computeHash(UserBehavior ub) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            String input = ub.getUserId() + "|" + ub.getItemId() + "|"
                    + ub.getTimestamp() + "|" + ub.getBehavior();
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash).substring(0, 16); // 取前16位
        } catch (NoSuchAlgorithmException e) {
            return Integer.toHexString(ub.hashCode());
        }
    }
}
