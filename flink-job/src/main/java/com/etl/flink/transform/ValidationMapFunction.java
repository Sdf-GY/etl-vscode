package com.etl.flink.transform;

import com.etl.common.model.UserBehavior;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 数据校验函数
 * 过滤无效/脏数据，记录过滤统计
 */
public class ValidationMapFunction extends RichMapFunction<UserBehavior, UserBehavior> {
    private static final Logger log = LoggerFactory.getLogger(ValidationMapFunction.class);

    private transient Counter validCounter;
    private transient Counter invalidCounter;

    @Override
    public void open(Configuration parameters) {
        validCounter = getRuntimeContext()
                .getMetricGroup()
                .counter("valid_records");
        invalidCounter = getRuntimeContext()
                .getMetricGroup()
                .counter("invalid_records");
    }

    @Override
    public UserBehavior map(UserBehavior record) {
        // 校验规则
        if (record == null) {
            invalidCounter.inc();
            return null;
        }

        // userId 不能为空
        if (record.getUserId() == null || record.getUserId().isEmpty()) {
            invalidCounter.inc();
            log.debug("过滤: userId 为空");
            return null;
        }

        // itemId 不能为空
        if (record.getItemId() == null || record.getItemId().isEmpty()) {
            invalidCounter.inc();
            log.debug("过滤: itemId 为空, userId={}", record.getUserId());
            return null;
        }

        // behavior 类型校验
        String behavior = record.getBehavior();
        if (!"view".equals(behavior) && !"click".equals(behavior)
                && !"add_cart".equals(behavior) && !"purchase".equals(behavior)) {
            invalidCounter.inc();
            log.debug("过滤: 无效 behavior '{}', userId={}", behavior, record.getUserId());
            return null;
        }

        // 时间戳不能为未来
        if (record.getTimestamp() > System.currentTimeMillis() + 3600_000) {
            invalidCounter.inc();
            log.debug("过滤: 时间戳异常 (未来时间), userId={}", record.getUserId());
            return null;
        }

        validCounter.inc();
        return record;
    }
}
