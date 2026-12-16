package com.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
class Dolphin {
    private final ConfigurationValues config;
    private final Json json;
    private final String url;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5))
        .followRedirects(HttpClient.Redirect.NEVER).build();

    Dolphin(ConfigurationValues config, Json json, @Value("${warehouse.scheduler-url}") String url) {
        this.config = config;
        this.json = json;
        this.url = url.replaceAll("/+$", "");
    }

    String submit(String runId) {
        JsonNode settings = settings();
        String project = code(settings, "projectCode");
        String workflow = code(settings, "processDefinitionCode");
        String endpoint = "/projects/" + project + "/executors/start-process-instance";
        Map<String, String> params = new LinkedHashMap<>();
        params.put("processDefinitionCode", workflow);
        params.put("scheduleTime", "");
        params.put("failureStrategy", "END");
        params.put("warningType", "NONE");
        params.put("startParams", json.write(Map.of("run_id", runId)));
        params.put("execType", "START_PROCESS");
        params.put("tenantCode", "warehouse");
        params.put("workerGroup", "default");
        params.put("runMode", "RUN_MODE_SERIAL");
        params.put("timeout", "60");
        String form = params.entrySet().stream().map(entry -> entry.getKey() + "=" +
            URLEncoder.encode(entry.getValue(), StandardCharsets.UTF_8)).collect(Collectors.joining("&"));
        JsonNode response = request(endpoint, settings.path("token").asText(), form);
        String trigger = response.path("data").asText();
        if (!trigger.matches("[0-9]{1,20}")) throw Api.unavailable("调度接受了任务，但未回传触发编号");
        return trigger;
    }

    record Instance(String id,String state) {}

    Instance findInstance(String trigger) {
        if (!trigger.matches("[0-9]{1,20}")) throw Api.unavailable("调度触发编号无效");
        JsonNode settings = settings();
        String project = code(settings, "projectCode");
        JsonNode response = request("/projects/" + project + "/process-instances/trigger?triggerCode=" + trigger,
            settings.path("token").asText(), null);
        for (JsonNode record : response.path("data")) {
            String id = record.path("id").asText();
            if (id.matches("[0-9]{1,20}")) return new Instance(id,record.path("state").asText());
        }
        return null;
    }

    private JsonNode settings() {
        try {
            return json.read(Files.readString(config.workDir.resolve("scheduler.json")));
        } catch (java.io.IOException error) {
            throw Api.unavailable("DolphinScheduler 工作流尚未初始化");
        }
    }

    private String code(JsonNode settings, String key) {
        String value = settings.path(key).asText();
        if (!value.matches("[0-9]{1,20}")) throw Api.unavailable("DolphinScheduler 工作流配置无效");
        return value;
    }

    private JsonNode request(String path, String token, String form) {
        if (token.isBlank()) throw Api.unavailable("DolphinScheduler 服务令牌缺失");
        try {
            var builder = HttpRequest.newBuilder(URI.create(url + path)).timeout(Duration.ofSeconds(12))
                .header("token", token);
            if (form != null) builder.header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form));
            HttpResponse<String> response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) throw Api.unavailable("DolphinScheduler 拒绝了请求");
            JsonNode body = json.read(response.body());
            if (body.path("code").asInt(-1) != 0) throw Api.unavailable("调度请求失败，请检查工作流和调度服务");
            return body;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw Api.unavailable("调度调用已中止");
        } catch (java.io.IOException error) {
            throw Api.unavailable("无法连接 DolphinScheduler");
        }
    }
}
