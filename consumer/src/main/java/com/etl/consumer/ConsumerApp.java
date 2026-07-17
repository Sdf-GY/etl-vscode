package com.etl.consumer;

import com.etl.common.config.ETLConfig;
import com.etl.common.model.EnrichedRecord;
import com.etl.common.util.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Consumer 主入口
 *
 * 从 Kafka processed-user-behavior topic 消费增强后的数据，
 * 批量写入 H2 目标数据库
 *
 * 用法:
 *   java -jar consumer.jar
 *   java -jar consumer.jar --batch-mode  (消费一批后自动退出)
 */
public class ConsumerApp {
    private static final Logger log = LoggerFactory.getLogger(ConsumerApp.class);

    public static void main(String[] args) throws InterruptedException {
        log.info("========================================");
        log.info("  ETL Consumer - 数据加载模块");
        log.info("========================================");

        // 解析参数
        boolean batchMode = false;
        int maxRecords = Integer.MAX_VALUE;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--batch-mode":
                    batchMode = true;
                    break;
                case "--max-records":
                    maxRecords = Integer.parseInt(args[++i]);
                    break;
            }
        }

        // 初始化
        ETLConfig config = new ETLConfig();
        Metrics metrics = new Metrics();
        KafkaSubscriber subscriber = new KafkaSubscriber(config);
        TargetDBWriter writer = new TargetDBWriter(config);
        BatchInsertManager batchManager = new BatchInsertManager(config, writer, subscriber, metrics);
        ConsoleReporter reporter = new ConsoleReporter();

        // 优雅关闭
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("收到关闭信号...");
            batchManager.drainAndClose();
            reporter.finalReport(metrics, metrics.get("consumer.written"));
            subscriber.close();
            writer.close();
        }));

        log.info("运行模式: {}", batchMode ? "BATCH (消费后退出)" : "STREAMING (持续消费)");
        log.info("批量大小: {} 条", config.getBatchSize());

        long totalConsumed = 0;
        int emptyPolls = 0;
        final int MAX_EMPTY_POLLS = 10;  // 10次空拉取后退出

        try {
            while (totalConsumed < maxRecords) {

                // 1. 拉取数据
                List<EnrichedRecord> records = subscriber.poll();
                int recordCount = records.size();

                if (recordCount > 0) {
                    // 2. 加入批量写入缓冲
                    batchManager.addAll(records);

                    totalConsumed += recordCount;
                    metrics.add("consumer.total", recordCount);
                    emptyPolls = 0;

                    // 3. 每 1000 条打印报告
                    if (totalConsumed % 1000 <= recordCount) {
                        reporter.report(metrics, totalConsumed);
                    }

                } else {
                    // 没有拉取到数据
                    emptyPolls++;

                    if (batchMode && emptyPolls >= MAX_EMPTY_POLLS) {
                        log.info("批量模式: {} 次空拉取, 数据已消费完毕", MAX_EMPTY_POLLS);
                        break;
                    }

                    // Flush 剩余缓冲区数据
                    if (batchManager.getBufferSize() > 0) {
                        batchManager.flush();
                    }

                    Thread.sleep(100);
                }
            }
        } finally {
            // 最终 drain
            batchManager.drainAndClose();

            log.info("========================================");
            log.info("  最终统计");
            log.info("========================================");
            log.info("  总消费: {} 条", totalConsumed);
            log.info("  写入 DB: {} 条", metrics.get("consumer.written"));
            log.info("  目标库总行数: {} 行", writer.countRecords());
            log.info("  错误: {} 条", metrics.get("consumer.errors"));
            log.info("========================================");

            subscriber.close();
            writer.close();
        }
    }
}
