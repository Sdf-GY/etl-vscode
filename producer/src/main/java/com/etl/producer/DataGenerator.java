package com.etl.producer;

import com.etl.common.model.UserBehavior;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;

/**
 * 模拟数据生成器
 * 生成逼真的电商用户行为数据
 */
public class DataGenerator {
    private static final Logger log = LoggerFactory.getLogger(DataGenerator.class);

    private static final String[] CATEGORIES = {
        "电子产品", "服装鞋包", "食品饮料", "家居用品",
        "图书音像", "运动户外", "汽车用品", "母婴用品"
    };

    private static final String[] BEHAVIORS = {"view", "view", "view", "view",
                                               "click", "click", "click",
                                               "add_cart", "add_cart",
                                               "purchase"};  // 按比例分布：40% view, 30% click, 20% add_cart, 10% purchase

    private static final String[] DEVICE_TYPES = {"mobile", "mobile", "mobile", "pc", "pc", "tablet"};

    private static final String[] IP_PREFIXES = {
        "192.168", "10.0", "10.1", "100.50", "100.51",
        "200.30", "200.31", "172.16"
    };

    private static final String[] REGIONS = {
        "北京", "上海", "广州", "深圳", "杭州", "成都", "武汉", "南京"
    };

    private static final int[] USER_ID_RANGE = {1001, 1300};  // 300 个用户

    private final Random random = new Random();

    /**
     * 生成指定数量的用户行为数据
     */
    public List<UserBehavior> generate(int count) {
        log.info("开始生成 {} 条用户行为数据...", count);
        List<UserBehavior> records = new ArrayList<>(count);
        long baseTime = System.currentTimeMillis();

        for (int i = 0; i < count; i++) {
            UserBehavior record = new UserBehavior(
                generateUserId(),
                generateItemId(),
                pick(CATEGORIES),
                pick(BEHAVIORS),
                baseTime + (i * random.nextInt(100)),  // 模拟时间序列
                UUID.randomUUID().toString().substring(0, 8),
                pick(DEVICE_TYPES),
                generateIp()
            );
            records.add(record);

            if ((i + 1) % 1000 == 0) {
                log.info("已生成: {}/{} 条", i + 1, count);
            }
        }
        log.info("数据生成完成: {} 条", count);
        return records;
    }

    /**
     * 持续生成数据（流式模式）
     */
    public UserBehavior generateOne() {
        return new UserBehavior(
            generateUserId(),
            generateItemId(),
            pick(CATEGORIES),
            pick(BEHAVIORS),
            System.currentTimeMillis(),
            UUID.randomUUID().toString().substring(0, 8),
            pick(DEVICE_TYPES),
            generateIp()
        );
    }

    private String generateUserId() {
        return "U-" + (USER_ID_RANGE[0] + random.nextInt(USER_ID_RANGE[1] - USER_ID_RANGE[0]));
    }

    private String generateItemId() {
        return "ITEM-" + (10000 + random.nextInt(90000));
    }

    private String generateIp() {
        String prefix = pick(IP_PREFIXES);
        return prefix + "." + random.nextInt(255) + "." + random.nextInt(255);
    }

    private String pick(String[] array) {
        return array[random.nextInt(array.length)];
    }
}
