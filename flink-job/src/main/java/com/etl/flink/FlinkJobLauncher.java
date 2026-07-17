package com.etl.flink;

import com.etl.common.config.ETLConfig;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Flink Job 启动器
 *
 * 用法:
 *   java -jar flink-job.jar --mode batch
 *   java -jar flink-job.jar --mode stream
 */
public class FlinkJobLauncher {
    private static final Logger log = LoggerFactory.getLogger(FlinkJobLauncher.class);

    public static void main(String[] args) throws Exception {
        log.info("========================================");
        log.info("  ETL Flink Job - 数据转换模块");
        log.info("========================================");

        // 解析参数
        String mode = "stream";
        for (int i = 0; i < args.length; i++) {
            if ("--mode".equals(args[i])) {
                mode = args[++i];
            }
        }

        ETLConfig config = new ETLConfig();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        if ("batch".equalsIgnoreCase(mode)) {
            log.info("运行模式: BATCH");
            env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        } else {
            log.info("运行模式: STREAMING");
            env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

            // 配置 Checkpoint（仅流模式）
            env.enableCheckpointing(config.getCheckpointIntervalMs());

            CheckpointConfig ckConfig = env.getCheckpointConfig();
            ckConfig.setMinPauseBetweenCheckpoints(5000);
            ckConfig.setTolerableCheckpointFailureNumber(3);

            // Checkpoint 存储路径
            String ckPath = config.getHdfsUri() + config.getHdfsCheckpointPath();
            ckConfig.setCheckpointStorage(ckPath);
            log.info("Checkpoint 存储路径: {}", ckPath);
        }

        env.setParallelism(config.getParallelism());
        log.info("并行度: {}", config.getParallelism());

        // 执行 ETL Job
        if ("batch".equalsIgnoreCase(mode)) {
            BatchETLJob.execute(env, config);
        } else {
            StreamingETLJob.execute(env, config);
        }

        log.info("========================================");
        log.info("  Flink Job 已退出");
        log.info("========================================");
    }
}
