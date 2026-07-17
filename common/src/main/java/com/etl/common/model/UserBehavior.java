package com.etl.common.model;

/**
 * 用户行为数据 POJO（源数据结构）
 * 模拟电商平台的用户行为日志
 */
public class UserBehavior {
    private String userId;       // 用户ID
    private String itemId;       // 商品ID
    private String category;     // 商品分类
    private String behavior;     // 行为类型: view, click, add_cart, purchase
    private long timestamp;      // 行为时间戳（毫秒）
    private String sessionId;    // 会话ID
    private String deviceType;   // 设备类型: mobile, pc, tablet
    private String ipAddress;    // IP地址

    public UserBehavior() {}

    public UserBehavior(String userId, String itemId, String category, String behavior,
                        long timestamp, String sessionId, String deviceType, String ipAddress) {
        this.userId = userId;
        this.itemId = itemId;
        this.category = category;
        this.behavior = behavior;
        this.timestamp = timestamp;
        this.sessionId = sessionId;
        this.deviceType = deviceType;
        this.ipAddress = ipAddress;
    }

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

    @Override
    public String toString() {
        return "UserBehavior{userId='" + userId + "', itemId='" + itemId +
               "', category='" + category + "', behavior='" + behavior +
               "', timestamp=" + timestamp + "}";
    }
}
