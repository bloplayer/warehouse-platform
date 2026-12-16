package com.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

@RestController
@RequestMapping("/api/admin")
class ManagementEndpoints {
    private final Registry registry;
    private final Sources sources;
    private final Warehouse warehouse;
    private final Metrics metrics;
    private final Doris doris;
    private final AiClient ai;
    private final Accounts accounts;
    private final Json json;

    ManagementEndpoints(Registry registry,Sources sources,Warehouse warehouse,Metrics metrics,Doris doris,
                        AiClient ai,Accounts accounts,Json json) {
        this.registry=registry; this.sources=sources; this.warehouse=warehouse; this.metrics=metrics; this.doris=doris;
        this.ai=ai; this.accounts=accounts; this.json=json;
    }

    @GetMapping("/setup")
    ObjectNode setup() {
        boolean published = !registry.records().list("DATASET").isEmpty();
        return json.map().put("sourceConnected",!registry.records().list("SOURCE").isEmpty())
            .put("modelConfigured",registry.records().named("AI_CONFIG","default") != null)
            .put("metadataSynced",published).put("published",published).put("firstGrant",registry.records().anyGrant());
    }

    @GetMapping("/sources")
    List<ObjectNode> sources() { return registry.list("SOURCE"); }

    @PostMapping("/sources")
    ObjectNode source(@RequestBody JsonNode body) { return sources.save(null,body); }

    @PutMapping("/sources/{id}")
    ObjectNode source(@PathVariable long id,@RequestBody JsonNode body) { return sources.save(id,body); }

    @PostMapping("/sources/{id}/test")
    Map<String,Object> sourceTest(@PathVariable long id) { return sources.test(id); }

    @GetMapping("/sources/{id}/tables")
    Object tables(@PathVariable long id,@RequestParam(required=false) String table) { return sources.tables(id,table); }

    @PostMapping(value="/uploads",consumes=MediaType.MULTIPART_FORM_DATA_VALUE)
    Map<String,String> upload(@RequestParam("file") MultipartFile file) { return sources.upload(file); }

    @GetMapping("/models")
    List<ObjectNode> models() { return registry.list("MODEL"); }

    @PostMapping("/models")
    ObjectNode model(@RequestBody JsonNode body) { return warehouse.model(null,body); }

    @PutMapping("/models/{id}")
    ObjectNode model(@PathVariable long id,@RequestBody JsonNode body) { return warehouse.model(id,body); }

    @GetMapping("/models/{id}/versions")
    List<ObjectNode> modelVersions(@PathVariable long id) { return registry.versions("MODEL",id); }

    @GetMapping("/jobs")
    List<ObjectNode> jobs() { return registry.list("JOB"); }

    @PostMapping("/jobs")
    ObjectNode job(@RequestBody JsonNode body) { return warehouse.job(null,body); }

    @PutMapping("/jobs/{id}")
    ObjectNode job(@PathVariable long id,@RequestBody JsonNode body) { return warehouse.job(id,body); }

    @GetMapping("/jobs/{id}/runs")
    List<ObjectNode> runs(@PathVariable long id) { return warehouse.history(id); }

    @PostMapping("/jobs/{id}/runs")
    ObjectNode start(@PathVariable long id,@RequestBody(required=false) JsonNode body,@AuthenticationPrincipal Actor actor) {
        return warehouse.start(id,body == null ? json.map() : body,actor);
    }

    @GetMapping("/runs/{id}")
    ObjectNode run(@PathVariable String id) { return warehouse.run(id); }

    @PostMapping("/runs/{id}/retry")
    ObjectNode retry(@PathVariable String id,@AuthenticationPrincipal Actor actor) { return warehouse.retry(id,actor); }

    @GetMapping("/datasets")
    List<ObjectNode> datasets() { return registry.list("DATASET"); }

    @GetMapping("/datasets/{id}/versions")
    List<ObjectNode> datasetVersions(@PathVariable long id) { return registry.versions("DATASET",id); }

    @PostMapping("/datasets/{id}/publish")
    ObjectNode publishDataset(@PathVariable long id,@RequestBody JsonNode body) {
        return warehouse.republish(id,Json.must(body,"runId",36));
    }

    @GetMapping("/metrics")
    List<ObjectNode> metrics() { return registry.list("METRIC"); }

    @PostMapping("/metrics")
    ObjectNode metric(@RequestBody JsonNode body) { return metrics.save(null,body); }

    @PutMapping("/metrics/{id}")
    ObjectNode metric(@PathVariable long id,@RequestBody JsonNode body) { return metrics.save(id,body); }

    @PostMapping("/metrics/{id}/publish")
    ObjectNode publishMetric(@PathVariable long id) { return metrics.publish(id); }

    @GetMapping("/metrics/{id}/versions")
    List<ObjectNode> metricVersions(@PathVariable long id) { return registry.versions("METRIC",id); }

    @PostMapping("/metrics/{id}/validate")
    ObjectNode validateMetric(@PathVariable long id,@RequestBody JsonNode body) throws InterruptedException {
        ObjectNode metric = registry.view(registry.need("METRIC",id));
        var dataset = registry.published(registry.need("DATASET",Json.number(metric,"datasetId")));
        JsonNode expected = body.path("expectedRows");
        if (!expected.isArray() || expected.size() > Metrics.ROW_LIMIT) throw Api.bad("必须提供预期结果行数组");
        var plan = metrics.compile(metric,dataset,body.path("query"));
        var control = new Doris.Control(Instant.now().plusSeconds(10));
        var reference = body.path("referenceSql").asText("");
        var benchmark = reference.isBlank() ? null : metrics.benchmark(plan,dataset,reference);
        var outcome = doris.execute(plan,control);
        var response = json.map();
        response.set("result",outcome);
        boolean matches = matchesExpected(expected,outcome);
        if (benchmark != null) {
            var actual = doris.execute(benchmark,control);
            response.set("referenceResult",actual);
            matches &= matchesExpected(expected,actual);
        }
        return response.put("matches",matches);
    }

    private boolean matchesExpected(JsonNode expected, JsonNode result) {
        return Set.of("SUCCESS","NO_DATA").contains(result.path("status").asText()) &&
            !result.path("truncated").asBoolean() && matchingValues(expected,result.path("rows"));
    }

    static boolean matchingValues(JsonNode expected,JsonNode actual) {
        if (expected.isNumber() && actual.isNumber()) return expected.decimalValue().compareTo(actual.decimalValue()) == 0;
        if (!expected.isArray() || !actual.isArray()) return expected.equals(actual);
        if (expected.size() != actual.size()) return false;
        for (int i = 0; i < expected.size(); i++) {
            if (!matchingValues(expected.get(i),actual.get(i))) return false;
        }
        return true;
    }

    @GetMapping("/users/{id}/grants")
    Map<String,List<Long>> grants(@PathVariable long id) {
        if (accounts.get(id) == null) throw Api.missing("用户不存在");
        return Map.of("datasetIds",registry.records().grants(id));
    }

    @PutMapping("/users/{id}/grants")
    Map<String,List<Long>> grants(@PathVariable long id,@RequestBody JsonNode body) {
        if (accounts.get(id) == null) throw Api.missing("用户不存在");
        var array = body.path("datasetIds");
        if (!array.isArray() || array.size() > 500) throw Api.bad("无效的数据集授权列表");
        Set<Long> datasets = new LinkedHashSet<>();
        for (JsonNode entry : array) {
            if (!entry.isIntegralNumber() || !entry.canConvertToLong() || entry.asLong() < 1) throw Api.bad("授权数据集编号无效");
            datasets.add(entry.asLong());
        }
        registry.replaceGrants(id,List.copyOf(datasets));
        return grants(id);
    }

    @GetMapping("/model")
    ObjectNode model() { return ai.get(); }

    @PutMapping("/model")
    ObjectNode modelConfig(@RequestBody JsonNode body) { return ai.save(body); }

    @PostMapping("/model/test")
    JsonNode testModel(@RequestBody JsonNode body) throws InterruptedException { return ai.test(body); }

    @GetMapping("/audit")
    List<ObjectNode> audit() {
        return registry.records().audits().stream().map(row -> {
            var view = json.map().put("id",row.id()).put("requestId",row.requestId()).put("accountId",row.accountId())
                .put("action",row.action()).put("status",row.status()).put("createdAt",row.createdAt().toInstant().toString());
            view.set("detail",json.read(row.detail()));
            return view;
        }).toList();
    }
}

@RestController
class ConversationEndpoints {
    private final Conversations conversations;

    ConversationEndpoints(Conversations conversations) { this.conversations=conversations; }

    @GetMapping("/api/sessions")
    List<ChatRows.Session> sessions(@AuthenticationPrincipal Actor actor) { return conversations.sessions(actor); }

    @PostMapping("/api/sessions")
    ChatRows.Session session(@AuthenticationPrincipal Actor actor,@RequestBody JsonNode body) {
        return conversations.session(actor,body);
    }

    @GetMapping("/api/sessions/{id}/turns")
    List<ObjectNode> turns(@AuthenticationPrincipal Actor actor,@PathVariable long id) {
        return conversations.turns(actor,id);
    }

    @PostMapping("/api/sessions/{id}/turns")
    ResponseEntity<ObjectNode> ask(@AuthenticationPrincipal Actor actor,@PathVariable long id,@RequestBody JsonNode body) {
        return ResponseEntity.accepted().body(conversations.ask(actor,id,body));
    }

    @GetMapping("/api/turns/{id}")
    ObjectNode turn(@AuthenticationPrincipal Actor actor,@PathVariable String id) { return conversations.turn(actor,id); }

    @PostMapping("/api/turns/{id}/cancel")
    ObjectNode cancel(@AuthenticationPrincipal Actor actor,@PathVariable String id) { return conversations.cancel(actor,id); }

    @GetMapping("/api/turns/{id}/csv")
    ResponseEntity<String> csv(@AuthenticationPrincipal Actor actor,@PathVariable String id) {
        return ResponseEntity.ok().header("Content-Disposition","attachment; filename=\"result.csv\"")
            .header("Cache-Control","no-store").contentType(MediaType.parseMediaType("text/csv;charset=UTF-8"))
            .body(conversations.csv(actor,id));
    }

    @PostMapping("/internal/tools/{tool}")
    ObjectNode tool(@PathVariable String tool,@RequestBody JsonNode body,
                    @RequestHeader(value="X-Service-Key",required=false) String service,
                    @RequestHeader(value="Authorization",required=false) String token) throws InterruptedException {
        return conversations.tool(tool,service,token,body);
    }
}
