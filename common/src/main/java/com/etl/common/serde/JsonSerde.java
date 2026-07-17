package com.etl.common.serde;

import com.etl.common.model.EnrichedRecord;
import com.etl.common.model.UserBehavior;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * JSON 序列化/反序列化工具
 * 用于调试和对比（生产环境推荐用 Avro）
 */
public class JsonSerde {
    private static final Logger log = LoggerFactory.getLogger(JsonSerde.class);
    private static final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule());

    private JsonSerde() {}

    /**
     * 将对象序列化为 JSON 字符串
     */
    public static String toJson(Object obj) {
        try {
            return mapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            log.error("JSON serialization failed", e);
            throw new RuntimeException("Failed to serialize to JSON", e);
        }
    }

    /**
     * 将 JSON 字节数组反序列化为对象
     */
    public static <T> T fromJson(byte[] bytes, Class<T> clazz) {
        try {
            return mapper.readValue(bytes, clazz);
        } catch (IOException e) {
            log.error("JSON deserialization failed", e);
            throw new RuntimeException("Failed to deserialize from JSON", e);
        }
    }

    /**
     * 将 JSON 字符串反序列化为 UserBehavior
     */
    public static UserBehavior toUserBehavior(String json) {
        return fromJson(json.getBytes(), UserBehavior.class);
    }

    /**
     * 将 JSON 字节反序列化为 EnrichedRecord
     */
    public static EnrichedRecord toEnrichedRecord(byte[] bytes) {
        return fromJson(bytes, EnrichedRecord.class);
    }
}
