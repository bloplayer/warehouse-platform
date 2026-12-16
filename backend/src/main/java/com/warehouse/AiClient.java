package com.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.ZoneId;
import org.springframework.stereotype.Service;

@Service
class AiClient {
    private final Registry registry;
    private final ConfigurationValues config;
    private final Json json;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(4))
        .followRedirects(HttpClient.Redirect.NEVER).build();

    AiClient(Registry registry, ConfigurationValues config, Json json) {
        this.registry = registry;
        this.config = config;
        this.json = json;
    }

    ObjectNode get() {
        var entry = registry.records().named("AI_CONFIG","default");
        return entry == null ? json.map() : registry.view(entry);
    }

    ObjectNode save(JsonNode body) {
        var entry = registry.records().named("AI_CONFIG","default");
        var prepared = prepare(body,entry);
        String encrypted = config.encrypt(prepared.remove("api_key").asText());
        return registry.save("AI_CONFIG",entry == null ? null : entry.id(),"default",json.body(body)
            .retain("baseUrl","model","timeoutMs","timezone"),encrypted);
    }

    JsonNode test(JsonNode body) throws InterruptedException {
        return send("/internal/model/test",prepare(body,registry.records().named("AI_CONFIG","default")),Duration.ofSeconds(62));
    }

    ObjectNode current() {
        var entry = registry.records().named("AI_CONFIG","default");
        if (entry == null) throw Api.unavailable("尚未配置模型服务");
        return prepare(json.read(entry.payload()),entry);
    }

    private ObjectNode prepare(JsonNode spec, Records.Entry entry) {
        String base = Json.must(spec,"baseUrl",500);
        config.requireModel(base);
        String model = Json.must(spec,"model",200);
        String zone = spec.path("timezone").asText("Asia/Shanghai");
        try { ZoneId.of(zone); } catch (java.time.DateTimeException error) { throw Api.bad("模型时区格式无效"); }
        int limit = spec.path("timeoutMs").asInt(15000);
        if (limit < 100 || limit > 60000) throw Api.bad("模型超时须在 100 至 60000 毫秒之间");
        String key = spec.path("apiKey").asText("");
        if (key.isBlank() && entry != null) {
            var previous = java.net.URI.create(json.read(entry.payload()).path("baseUrl").asText());
            var requested = java.net.URI.create(base);
            int previousPort = previous.getPort() < 0 ? ("https".equalsIgnoreCase(previous.getScheme()) ? 443 : 80) : previous.getPort();
            int requestedPort = requested.getPort() < 0 ? ("https".equalsIgnoreCase(requested.getScheme()) ? 443 : 80) : requested.getPort();
            if (!previous.getScheme().equalsIgnoreCase(requested.getScheme()) ||
                !previous.getHost().equalsIgnoreCase(requested.getHost()) || previousPort != requestedPort) {
                throw Api.bad("更换模型服务地址时，请输入该服务的 API Key");
            }
            key = config.decrypt(entry.secret());
        }
        if (key.isBlank() || key.length() > 4096) throw Api.bad("模型 API Key 必须填写");
        return json.map().put("base_url",base).put("model",model).put("timeout_ms",limit)
            .put("api_key",key).put("timezone",zone);
    }

    JsonNode send(String path, JsonNode payload, Duration timeout) throws InterruptedException {
        var request = HttpRequest.newBuilder(config.aiUrl.resolve(path)).timeout(timeout)
            .header("Authorization","Bearer " + config.serviceKey).header("Content-Type","application/json")
            .POST(HttpRequest.BodyPublishers.ofString(json.write(payload))).build();
        try {
            HttpResponse<String> response = http.send(request,HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200 || response.body().length() > 3000000) {
                throw Api.unavailable("问数服务返回异常状态");
            }
            return json.read(response.body());
        } catch (java.net.http.HttpTimeoutException error) {
            throw new Api(org.springframework.http.HttpStatus.GATEWAY_TIMEOUT,"TIMEOUT","问数服务等待超时");
        } catch (java.io.IOException error) {
            throw Api.unavailable("无法访问问数服务");
        }
    }
}
