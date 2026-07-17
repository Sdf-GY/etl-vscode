package com.etl.common.model;

/**
 * 增强后记录 POJO（经过 Flink 转换后的数据结构）
 * 添加了衍生字段：行为价值、是否周末、地区、处理时间等
 */
public class EnrichedRecord {
    // 原始字段
    private String userId;
    private String itemId;
    private String category;
    private String behavior;
    private long timestamp;
    private String sessionId;
    private String deviceType;
    private String ipAddress;

    // 增强字段
    private int behaviorValue;          // 行为价值: view=1, click=3, add_cart=5, purchase=10
    private boolean isWeekend;          // 是否周末
    private String region;              // 地区（根据IP推导）
    private long processedAt;           // 处理时间戳
    private String recordHash;          // 记录哈希（去重用）
    private String sourceTopic;         // 来源Topic
    private int sourcePartition;        // 来源分区
    private long sourceOffset;          // 来源偏移量

    public EnrichedRecord() {}

    // Getters and Setters
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public String getItemId() { return itemId; }
    public void setItemId(String itemId) { this.itemId = itemId; }

    public String getCategory() { return category; }
    public void setCategory(String category) { this.category = category; }

    public String getBehavior() { return behavior; }
    public void setBehavior(String behavior) { this.behavior = behavior; }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }

    public String getSessionId() { return sessionId; }
    public void setSessionId(String sessionId) { this.sessionId = sessionId; }

    public String getDeviceType() { return deviceType; }
    public void setDeviceType(String deviceType) { this.deviceType = deviceType; }

    public String getIpAddress() { return ipAddress; }
    public void setIpAddress(String ipAddress) { this.ipAddress = ipAddress; }

    public int getBehaviorValue() { return behaviorValue; }
    public void setBehaviorValue(int behaviorValue) { this.behaviorValue = behaviorValue; }

    public boolean isWeekend() { return isWeekend; }
    public void setWeekend(boolean weekend) { isWeekend = weekend; }

    public String getRegion() { return region; }
    public void setRegion(String region) { this.region = region; }

    public long getProcessedAt() { return processedAt; }
    public void setProcessedAt(long processedAt) { this.processedAt = processedAt; }

    public String getRecordHash() { return recordHash; }
    public void setRecordHash(String recordHash) { this.recordHash = recordHash; }

    public String getSourceTopic() { return sourceTopic; }
    public void setSourceTopic(String sourceTopic) { this.sourceTopic = sourceTopic; }

    public int getSourcePartition() { return sourcePartition; }
    public void setSourcePartition(int sourcePartition) { this.sourcePartition = sourcePartition; }

    public long getSourceOffset() { return sourceOffset; }
    public void setSourceOffset(long sourceOffset) { this.sourceOffset = sourceOffset; }

    @Override
    public String toString() {
        return "EnrichedRecord{userId='" + userId + "', behavior='" + behavior +
               "', region='" + region + "', value=" + behaviorValue +
               ", isWeekend=" + isWeekend + "}";
    }
}
