package com.etl.consumer;

import com.etl.common.util.Metrics;

/**
 * 控制台统计报告器
 * 周期性输出消费进度和性能统计
 */
public class ConsoleReporter {

    private int reportCount = 0;

    /**
     * 输出当前统计
     */
    public void report(Metrics metrics, long totalRecords) {
        reportCount++;

        double throughput = metrics.throughput("consumer.written");
        double avgLatency = metrics.get("consumer.written") > 0
            ? (double) metrics.get("consumer.latency_ms") / metrics.get("consumer.written")
            : 0;

        System.out.printf(
            "[#%d] 已消费 %,d 条 | 吞吐量: %,.0f 条/秒 | 平均延迟: %.1fms | 写入: %,d | 错误: %,d%n",
            reportCount,
            totalRecords,
            throughput,
            avgLatency,
            metrics.get("consumer.written"),
            metrics.get("consumer.errors")
        );
    }

    /**
     * 输出最终汇总
     */
    public void finalReport(Metrics metrics, long totalRecords) {
        System.out.println();
        System.out.println("========================================");
        System.out.println("  消费完成 - 最终报告");
        System.out.println("========================================");
        System.out.printf("  总消费: %,d 条%n", totalRecords);
        System.out.printf("  总写入: %,d 条%n", metrics.get("consumer.written"));
        System.out.printf("  提交次数: %d%n", metrics.get("consumer.commits"));
        System.out.printf("  错误数: %,d%n", metrics.get("consumer.errors"));
        System.out.printf("  运行时间: %.1f 秒%n", metrics.elapsedSeconds());
        System.out.printf("  平均吞吐: %,.0f 条/秒%n", metrics.throughput("consumer.written"));
        System.out.println("========================================");
    }
}
