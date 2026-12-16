package com.warehouse;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.springframework.stereotype.Component;

@Component
class Json {
    final ObjectMapper mapper;

    Json(ObjectMapper mapper) { this.mapper = mapper; }

    ObjectNode map() { return mapper.createObjectNode(); }
    ObjectNode body(JsonNode node) {
        if (node == null || !node.isObject()) throw Api.bad("请求必须是 JSON 对象");
        return ((ObjectNode) node).deepCopy();
    }
    JsonNode read(String text) {
        if (text == null) return mapper.nullNode();
        try {
            return mapper.readTree(text);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("持久化记录格式无效");
        }
    }
    String write(Object object) {
        try {
            return mapper.writeValueAsString(object);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("无法序列化平台数据");
        }
    }
    static String must(JsonNode object, String name, int max) {
        JsonNode field = object.path(name);
        if (!field.isTextual() || field.textValue().isBlank() || field.textValue().length() > max) {
            throw Api.bad(name + " 缺失或格式无效");
        }
        return field.textValue().strip();
    }
    static String id(JsonNode node, String name) {
        String value = must(node, name, 100);
        identifier(value);
        return value;
    }
    static void identifier(String name) {
        if (!name.matches("[a-z][a-z0-9_]{0,95}")) throw Api.bad("无效标识符：" + name);
    }
    static long number(JsonNode object, String name) {
        JsonNode field = object.path(name);
        if (!field.isIntegralNumber() || !field.canConvertToLong() || field.longValue() < 1) {
            throw Api.bad(name + " 必须是正整数");
        }
        return field.longValue();
    }
    static List<String> strings(JsonNode object, String name, int count) {
        JsonNode value = object.path(name);
        if (value.isMissingNode() || value.isNull()) return List.of();
        if (!value.isArray() || value.size() > count) throw Api.bad(name + " 必须是长度受限的数组");
        List<String> result = new ArrayList<>();
        for (JsonNode item : value) {
            if (!item.isTextual() || item.textValue().isBlank() || item.textValue().length() > 200) {
                throw Api.bad(name + " 包含无效元素");
            }
            result.add(item.textValue());
        }
        return List.copyOf(result);
    }
    static Instant instant(JsonNode object, String name, Instant fallback) {
        JsonNode value = object.path(name);
        if (value.isMissingNode() || value.isNull() || value.asText().isBlank()) return fallback;
        try {
            return Instant.parse(value.asText());
        } catch (java.time.format.DateTimeParseException error) {
            throw Api.bad(name + " 必须是 ISO 8601 UTC 时间");
        }
    }
}
