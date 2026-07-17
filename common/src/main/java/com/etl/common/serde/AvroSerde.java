package com.etl.common.serde;

import com.etl.common.model.EnrichedRecord;
import com.etl.common.model.UserBehavior;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

/**
 * Avro 序列化/反序列化工具
 * 使用 GenericRecord 方式，无需代码生成
 * 支持 UserBehavior 和 EnrichedRecord 两种数据模型
 */
public class AvroSerde {
    private static final Logger log = LoggerFactory.getLogger(AvroSerde.class);

    // Avro Schema 定义（内嵌，无需外部文件）
    public static final String USER_BEHAVIOR_SCHEMA = "{"
            + "\"type\":\"record\","
            + "\"name\":\"UserBehavior\","
            + "\"namespace\":\"com.etl.common.model\","
            + "\"fields\":["
            + "  {\"name\":\"userId\",\"type\":\"string\"},"
            + "  {\"name\":\"itemId\",\"type\":\"string\"},"
            + "  {\"name\":\"category\",\"type\":\"string\"},"
            + "  {\"name\":\"behavior\",\"type\":\"string\"},"
            + "  {\"name\":\"timestamp\",\"type\":\"long\"},"
            + "  {\"name\":\"sessionId\",\"type\":\"string\"},"
            + "  {\"name\":\"deviceType\",\"type\":\"string\"},"
            + "  {\"name\":\"ipAddress\",\"type\":\"string\"}"
            + "]}";

    public static final String ENRICHED_RECORD_SCHEMA = "{"
            + "\"type\":\"record\","
            + "\"name\":\"EnrichedRecord\","
            + "\"namespace\":\"com.etl.common.model\","
            + "\"fields\":["
            + "  {\"name\":\"userId\",\"type\":\"string\"},"
            + "  {\"name\":\"itemId\",\"type\":\"string\"},"
            + "  {\"name\":\"category\",\"type\":\"string\"},"
            + "  {\"name\":\"behavior\",\"type\":\"string\"},"
            + "  {\"name\":\"timestamp\",\"type\":\"long\"},"
            + "  {\"name\":\"sessionId\",\"type\":\"string\"},"
            + "  {\"name\":\"deviceType\",\"type\":\"string\"},"
            + "  {\"name\":\"ipAddress\",\"type\":\"string\"},"
            + "  {\"name\":\"behaviorValue\",\"type\":\"int\"},"
            + "  {\"name\":\"isWeekend\",\"type\":\"boolean\"},"
            + "  {\"name\":\"region\",\"type\":\"string\"},"
            + "  {\"name\":\"processedAt\",\"type\":\"long\"},"
            + "  {\"name\":\"recordHash\",\"type\":\"string\"},"
            + "  {\"name\":\"sourceTopic\",\"type\":\"string\"},"
            + "  {\"name\":\"sourcePartition\",\"type\":\"int\"},"
            + "  {\"name\":\"sourceOffset\",\"type\":\"long\"}"
            + "]}";

    private static final Schema userBehaviorSchema = new Schema.Parser().parse(USER_BEHAVIOR_SCHEMA);
    private static final Schema enrichedRecordSchema = new Schema.Parser().parse(ENRICHED_RECORD_SCHEMA);

    private AvroSerde() {}

    // ==================== UserBehavior 序列化/反序列化 ====================

    /**
     * 将 UserBehavior POJO 序列化为 Avro 字节数组
     */
    public static byte[] serializeUserBehavior(UserBehavior ub) {
        try {
            GenericRecord record = new GenericData.Record(userBehaviorSchema);
            record.put("userId", ub.getUserId());
            record.put("itemId", ub.getItemId());
            record.put("category", ub.getCategory());
            record.put("behavior", ub.getBehavior());
            record.put("timestamp", ub.getTimestamp());
            record.put("sessionId", ub.getSessionId());
            record.put("deviceType", ub.getDeviceType());
            record.put("ipAddress", ub.getIpAddress());
            return serialize(record, userBehaviorSchema);
        } catch (IOException e) {
            log.error("Failed to serialize UserBehavior", e);
            throw new RuntimeException("Avro serialization error", e);
        }
    }

    /**
     * 将 Avro 字节数组反序列化为 UserBehavior POJO
     */
    public static UserBehavior deserializeUserBehavior(byte[] bytes) {
        try {
            GenericRecord record = deserialize(bytes, userBehaviorSchema);
            UserBehavior ub = new UserBehavior();
            ub.setUserId(record.get("userId").toString());
            ub.setItemId(record.get("itemId").toString());
            ub.setCategory(record.get("category").toString());
            ub.setBehavior(record.get("behavior").toString());
            ub.setTimestamp((long) record.get("timestamp"));
            ub.setSessionId(record.get("sessionId") != null ? record.get("sessionId").toString() : null);
            ub.setDeviceType(record.get("deviceType") != null ? record.get("deviceType").toString() : null);
            ub.setIpAddress(record.get("ipAddress") != null ? record.get("ipAddress").toString() : null);
            return ub;
        } catch (IOException e) {
            log.error("Failed to deserialize UserBehavior", e);
            throw new RuntimeException("Avro deserialization error", e);
        }
    }

    // ==================== EnrichedRecord 序列化/反序列化 ====================

    /**
     * 将 EnrichedRecord POJO 序列化为 Avro 字节数组
     */
    public static byte[] serializeEnrichedRecord(EnrichedRecord er) {
        try {
            GenericRecord record = new GenericData.Record(enrichedRecordSchema);
            record.put("userId", er.getUserId());
            record.put("itemId", er.getItemId());
            record.put("category", er.getCategory());
            record.put("behavior", er.getBehavior());
            record.put("timestamp", er.getTimestamp());
            record.put("sessionId", er.getSessionId());
            record.put("deviceType", er.getDeviceType());
            record.put("ipAddress", er.getIpAddress());
            record.put("behaviorValue", er.getBehaviorValue());
            record.put("isWeekend", er.isWeekend());
            record.put("region", er.getRegion());
            record.put("processedAt", er.getProcessedAt());
            record.put("recordHash", er.getRecordHash());
            record.put("sourceTopic", er.getSourceTopic());
            record.put("sourcePartition", er.getSourcePartition());
            record.put("sourceOffset", er.getSourceOffset());
            return serialize(record, enrichedRecordSchema);
        } catch (IOException e) {
            log.error("Failed to serialize EnrichedRecord", e);
            throw new RuntimeException("Avro serialization error", e);
        }
    }

    /**
     * 将 Avro 字节数组反序列化为 EnrichedRecord POJO
     */
    public static EnrichedRecord deserializeEnrichedRecord(byte[] bytes) {
        try {
            GenericRecord record = deserialize(bytes, enrichedRecordSchema);
            EnrichedRecord er = new EnrichedRecord();
            er.setUserId(record.get("userId").toString());
            er.setItemId(record.get("itemId").toString());
            er.setCategory(record.get("category").toString());
            er.setBehavior(record.get("behavior").toString());
            er.setTimestamp((long) record.get("timestamp"));
            er.setSessionId(record.get("sessionId") != null ? record.get("sessionId").toString() : null);
            er.setDeviceType(record.get("deviceType") != null ? record.get("deviceType").toString() : null);
            er.setIpAddress(record.get("ipAddress") != null ? record.get("ipAddress").toString() : null);
            er.setBehaviorValue((int) record.get("behaviorValue"));
            er.setWeekend((boolean) record.get("isWeekend"));
            er.setRegion(record.get("region") != null ? record.get("region").toString() : null);
            er.setProcessedAt((long) record.get("processedAt"));
            er.setRecordHash(record.get("recordHash") != null ? record.get("recordHash").toString() : null);
            er.setSourceTopic(record.get("sourceTopic") != null ? record.get("sourceTopic").toString() : null);
            er.setSourcePartition((int) record.get("sourcePartition"));
            er.setSourceOffset((long) record.get("sourceOffset"));
            return er;
        } catch (IOException e) {
            log.error("Failed to deserialize EnrichedRecord", e);
            throw new RuntimeException("Avro deserialization error", e);
        }
    }

    // ==================== 底层 Avro 序列化方法 ====================

    private static byte[] serialize(GenericRecord record, Schema schema) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(schema);
        writer.write(record, encoder);
        encoder.flush();
        return out.toByteArray();
    }

    private static GenericRecord deserialize(byte[] bytes, Schema schema) throws IOException {
        BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
        GenericDatumReader<GenericRecord> reader = new GenericDatumReader<>(schema);
        return reader.read(null, decoder);
    }
}
