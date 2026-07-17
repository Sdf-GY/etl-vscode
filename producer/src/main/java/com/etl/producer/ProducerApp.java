package com.etl.producer;

import com.etl.common.config.ETLConfig;
import com.etl.common.model.UserBehavior;
import com.etl.common.util.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Producer 主入口
 *
 * 用法:
 *   java -jar producer.jar --mode batch --count 5000
 *   java -jar producer.jar --mode stream --sleep-ms 100
 */
public class ProducerApp {
    private static final Logger log = LoggerFactory.getLogger(ProducerApp.class);

    public static void main(String[] args) throws InterruptedException {
        log.info("========================================");
        log.info("  ETL Producer - 数据抽取模块");
        log.info("========================================");

        // 解析命令行参数
        String mode = "batch";
        int count = 5000;
        long sleepMs = 100;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--mode":
                    mode = args[++i];
                    break;
                case "--count":
                    count = Integer.parseInt(args[++i]);
                    break;
                case "--sleep-ms":
                    sleepMs = Long.parseLong(args[++i]);
                    break;
            }
        }

        // 初始化
        ETLConfig config = new ETLConfig();
        Metrics metrics = new Metrics();
        DataGenerator generator = new DataGenerator();
        KafkaPublisher publisher = new KafkaPublisher(config, metrics);

        // 注册优雅关闭
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("收到关闭信号，正在清理...");
            log.info("最终统计: {}", metrics.summary());
            publisher.close();
        }));

        try {
            if ("batch".equalsIgnoreCase(mode)) {
                // ========== 批量模式 ==========
                log.info("运行模式: BATCH | 数据量: {}", count);
                List<UserBehavior> records = generator.generate(count);
                publisher.publish(records);

                log.info("========================================");
                log.info("  批量推送完成!");
                log.info("  总记录数: {}", metrics.get("producer.records"));
                log.info("  成功数: {}", metrics.get("producer.success"));
                log.info("  失败数: {}", metrics.get("producer.errors"));
                log.info("  运行时间: {:.1f}s", metrics.elapsedSeconds());
                log.info("========================================");

            } else {
                // ========== 流式模式 ==========
                log.info("运行模式: STREAMING | 发送间隔: {}ms", sleepMs);
                log.info("按 Ctrl+C 停止...");

                while (!Thread.currentThread().isInterrupted()) {
                    UserBehavior record = generator.generateOne();
                    publisher.publishOne(record);
                    metrics.increment("producer.records");

                    // 每 100 条输出一次统计
                    if (metrics.get("producer.records") % 100 == 0) {
                        log.info("{}", metrics.summary());
                    }

                    Thread.sleep(sleepMs);
                }
            }
        } finally {
            publisher.close();
            log.info("Producer 已退出");
        }
    }
}
