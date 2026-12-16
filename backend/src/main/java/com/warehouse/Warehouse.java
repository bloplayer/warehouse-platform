package com.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.ibatis.annotations.*;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Mapper
interface Runs {
    record Run(String id, long jobId, String status, String schedulerId, String schedulerTrigger, int attempt, String spec,
               String evidence, String retryOf, Timestamp createdAt, Timestamp finishedAt) {}
    String FIELDS = "id,job_id AS jobId,status,scheduler_id AS schedulerId,scheduler_trigger AS schedulerTrigger,attempt,spec,evidence,retry_of AS retryOf,created_at AS createdAt,finished_at AS finishedAt";
    @Select("SELECT " + FIELDS + " FROM warehouse_run WHERE id=#{id}")
    Run get(String id);
    @Select("SELECT " + FIELDS + " FROM warehouse_run WHERE job_id=#{id} ORDER BY created_at DESC LIMIT 100")
    List<Run> list(long id);
    @Select("SELECT " + FIELDS + " FROM warehouse_run WHERE job_id=#{id} ORDER BY created_at DESC LIMIT 1")
    Run latest(long id);
    @Select("SELECT " + FIELDS + " FROM warehouse_run WHERE status IN ('QUEUED','RUNNING') LIMIT 200")
    List<Run> active();
    @Insert("INSERT INTO warehouse_run(id,job_id,status,attempt,spec,retry_of) VALUES(#{id},#{jobId},'QUEUED',#{attempt},#{spec},#{retryOf})")
    void add(@Param("id") String id,@Param("jobId") long jobId,@Param("attempt") int attempt,
             @Param("spec") String spec,@Param("retryOf") String retryOf);
    @Update("UPDATE warehouse_run SET status='RUNNING',scheduler_trigger=#{trigger} WHERE id=#{id} AND status='QUEUED'")
    void running(@Param("id") String id,@Param("trigger") String trigger);
    @Update("UPDATE warehouse_run SET scheduler_id=#{schedulerId} WHERE id=#{id} AND scheduler_id IS NULL")
    void instance(@Param("id") String id,@Param("schedulerId") String schedulerId);
    @Update("UPDATE warehouse_run SET status=#{status},evidence=#{evidence},finished_at=CURRENT_TIMESTAMP(6) WHERE id=#{id} AND status IN ('RUNNING','QUEUED')")
    int finish(@Param("id") String id,@Param("status") String status,@Param("evidence") String evidence);
    @Select("SELECT payload FROM warehouse_watermark WHERE job_id=#{id}")
    String watermark(long id);
    @Insert("INSERT INTO warehouse_watermark(job_id,payload) VALUES(#{id},#{payload}) ON DUPLICATE KEY UPDATE payload=#{payload}")
    void saveWatermark(@Param("id") long id, @Param("payload") String payload);
}

@Service
class Warehouse {
    private final Registry registry;
    private final Sources sources;
    private final Runs runs;
    private final Json json;
    private final ConfigurationValues config;
    private final Dolphin dolphin;
    private final TransactionTemplate transaction;
    private final ExecutorService dispatch = new ThreadPoolExecutor(2,2,0,TimeUnit.SECONDS,new ArrayBlockingQueue<>(32));
    private static final Set<String> CHECKS = Set.of("NOT_NULL","UNIQUE","ROW_COUNT","AGGREGATE");

    Warehouse(Registry registry, Sources sources, Runs runs, Json json, ConfigurationValues config,
              Dolphin dolphin, TransactionTemplate transaction) {
        this.registry = registry;
        this.sources = sources;
        this.runs = runs;
        this.json = json;
        this.config = config;
        this.dolphin = dolphin;
        this.transaction = transaction;
    }

    @jakarta.annotation.PreDestroy void close() { dispatch.shutdownNow(); }

    ObjectNode model(Long id, JsonNode body) {
        ObjectNode spec = json.body(body);
        String name = Json.id(spec, "name");
        if (!Set.of("DWD","DWS","ADS").contains(Json.must(spec,"layer",3))) throw Api.bad("请选择有效的数仓层");
        Json.must(spec,"sql",25000);
        Json.strings(spec,"dependsOn",30).forEach(Json::identifier);
        Json.strings(spec,"grain",30).forEach(Json::identifier);
        JsonNode checks = spec.path("quality");
        if (!checks.isMissingNode() && (!checks.isArray() || checks.size() > 30)) throw Api.bad("质量规则格式无效");
        for (JsonNode check : checks) {
            String kind = Json.must(check, "kind", 25);
            if (!CHECKS.contains(kind)) throw Api.bad("质量规则类型无效");
            if (Set.of("NOT_NULL","UNIQUE").contains(kind) && Json.strings(check, "columns", 30).isEmpty()) {
                throw Api.bad("质量规则必须选择字段");
            }
            if (kind.equals("AGGREGATE")) {
                Json.id(check,"column");
                if (!Set.of("SUM","MIN","MAX","AVG").contains(Json.must(check,"operation",10))) throw Api.bad("无效的汇总校验");
            }
            if (check.has("min") && !check.path("min").isNumber() || check.has("max") && !check.path("max").isNumber()) {
                throw Api.bad("质量阈值必须是数值");
            }
        }
        var params = spec.path("params");
        if (!params.isMissingNode()) {
            if (!params.isObject() || params.size() > 64) throw Api.bad("模型参数必须为对象，最多 64 项");
            params.fields().forEachRemaining(item -> {
                Json.identifier(item.getKey());
                if (Set.of("window_start","window_end").contains(item.getKey()) || !item.getValue().isValueNode()) {
                    throw Api.bad("参数使用保留名称或非标量值");
                }
            });
        }
        spec.put("writeMode", "SNAPSHOT");
        return registry.save("MODEL", id, name, spec, null);
    }

    ObjectNode job(Long id, JsonNode body) {
        ObjectNode spec = json.body(body);
        String name = Json.must(spec,"name",100);
        String input = Json.id(spec,"inputName");
        Json.id(spec,"dataset");
        String finalStep = Json.id(spec,"publicationStep");
        validateInput(spec);
        Set<String> ready = new java.util.HashSet<>(Set.of(input));
        for (JsonNode extra : additionalInputs(spec)) {
            if (!ready.add(Json.id(extra,"inputName"))) throw Api.bad("采集输入名称重复");
            if (!"FULL".equals(extra.path("mode").asText("FULL"))) throw Api.bad("附加输入需要全量快照");
            validateInput(extra);
        }
        var models = spec.path("modelIds");
        if (!models.isArray() || models.size() > 30 || models.isEmpty()) throw Api.bad("请按依赖顺序选择加工模型");
        boolean ads = false;
        for (JsonNode modelId : models) {
            if (!modelId.isIntegralNumber()) throw Api.bad("加工模型编号无效");
            var model = registry.need("MODEL", modelId.asLong());
            ObjectNode step = registry.view(model);
            if (!ready.containsAll(Json.strings(step,"dependsOn",30)) || !ready.add(model.name())) {
                throw Api.bad("加工模型顺序、依赖或名称冲突");
            }
            if (model.name().equals(finalStep) && step.path("layer").asText().equals("ADS")) ads = true;
        }
        if (!ads) throw Api.bad("必须选择已编排的 ADS 发布模型");
        String cron = spec.path("schedule").asText("");
        if (!cron.isBlank() && !CronExpression.isValidExpression(cron)) throw Api.bad("定时规则需要 6 段 Spring Cron 表达式");
        return registry.save("JOB",id,name,spec,null);
    }

    private JsonNode additionalInputs(JsonNode job) {
        var extra = job.path("additionalInputs");
        if (!extra.isMissingNode() && (!extra.isArray() || extra.size() > 19)) throw Api.bad("附加采集输入最多为 19 个");
        return extra;
    }

    private void validateInput(JsonNode spec) {
        var source = registry.need("SOURCE",Json.number(spec,"sourceId"));
        String kind = json.read(source.payload()).path("kind").asText();
        String mode = spec.path("mode").asText("FULL");
        if (!Set.of("FULL","INCREMENTAL").contains(mode)) throw Api.bad("未知采集方式");
        if (Sources.isJdbc(kind)) Json.must(spec,"table",200);
        var fields = spec.path("schema");
        if (!fields.isArray() || fields.isEmpty() || fields.size() > 200) throw Api.bad("请配置采集字段映射");
        Set<String> fieldNames = new java.util.HashSet<>();
        for (JsonNode field : fields) {
            if (!fieldNames.add(Json.id(field,"name"))) throw Api.bad("采集字段重复");
            if (!Json.must(field, "type", 30).matches("STRING|BOOLEAN|INT|BIGINT|DOUBLE|DATE|TIMESTAMP|DECIMAL\\([1-9][0-9]?,[0-9]{1,2}\\)")) {
                throw Api.bad("采集字段类型不受支持");
            }
        }
        List<String> key = Json.strings(spec,"primaryKey",20);
        if (!fieldNames.containsAll(key)) throw Api.bad("采集主键未出现在字段映射中");
        if (mode.equals("INCREMENTAL")) {
            if (!Sources.isJdbc(kind) || key.isEmpty()) throw Api.bad("增量采集需要关系数据库和业务主键");
            var cursor = spec.path("cursor");
            if (!fieldNames.contains(Json.id(cursor,"timestampField")) || !fieldNames.contains(Json.id(cursor,"keyField"))) {
                throw Api.bad("增量游标必须引用已映射字段");
            }
        }
    }

    List<ObjectNode> history(long jobId) {
        registry.need("JOB",jobId);
        return runs.list(jobId).stream().map(this::view).toList();
    }

    ObjectNode run(String id) { return view(requireRun(id)); }

    private Runs.Run requireRun(String id) {
        try { UUID.fromString(id); } catch (IllegalArgumentException error) { throw Api.missing("运行记录不存在"); }
        Runs.Run run = runs.get(id);
        if (run == null) throw Api.missing("运行记录不存在");
        return run;
    }

    private ObjectNode view(Runs.Run run) {
        ObjectNode view = json.map().put("id",run.id()).put("jobId",run.jobId()).put("status",run.status())
            .put("attempt",run.attempt()).put("schedulerId",run.schedulerId()).put("createdAt",run.createdAt().toInstant().toString());
        if (run.schedulerTrigger() != null) view.put("schedulerTrigger",run.schedulerTrigger());
        if (run.evidence() != null) view.set("evidence",json.read(run.evidence()));
        if (run.finishedAt() != null) view.put("finishedAt",run.finishedAt().toInstant().toString());
        Path log = folder(run.id()).resolve("spark.log");
        if (Files.isRegularFile(log)) {
            try (var channel = Files.newByteChannel(log)) {
                channel.position(Math.max(0, channel.size() - 16000));
                var buffer = java.nio.ByteBuffer.allocate(16000);
                channel.read(buffer);
                buffer.flip();
                String text = StandardCharsets.UTF_8.decode(buffer).toString()
                    .replaceAll("(?i)(password|passwd|token|secret)(\\s*[:=]\\s*)[^\\s,]+", "$1$2[隐藏]");
                view.put("log",text.replaceAll("jdbc:[^\\s'\"<>]+", "[JDBC 地址已隐藏]"));
            } catch (IOException ignored) { view.put("log","运行日志暂不可读取"); }
        }
        return view;
    }

    ObjectNode start(long id, JsonNode options, Actor actor) {
        return start(id,options,actor,null);
    }

    ObjectNode retry(String id, Actor actor) {
        Runs.Run before = requireRun(id);
        if (!before.status().equals("FAILED")) throw Api.conflict("只能重试失败批次");
        return start(before.jobId(),json.read(before.spec()).path("options"),actor,before);
    }

    private ObjectNode start(long jobId, JsonNode options, Actor actor, Runs.Run retry) {
        var entry = registry.need("JOB",jobId);
        var job = json.read(entry.payload());
        String runId = UUID.randomUUID().toString();
        Instant now = Instant.now();
        Instant end = Json.instant(options,"end",now);
        Instant start = Json.instant(options,"start",null);
        if (end.isAfter(now.plusSeconds(5)) || start != null && !start.isBefore(end)) throw Api.bad("运行时间窗口无效");
        if (start != null && !job.path("mode").asText().equals("INCREMENTAL")) {
            throw Api.bad("日期补数需要带时间游标的增量采集任务");
        }
        var source = registry.need("SOURCE",Json.number(job,"sourceId"));
        var settings = json.read(source.payload());
        var manifest = json.map().put("runId",runId);
        ObjectNode window = manifest.putObject("window").put("end",end.toString());
        if (start != null) window.put("start",start.toString());
        var inputs = manifest.putArray("inputs");
        var secrets = new java.util.LinkedHashMap<Path,String>();
        var revisions = json.map();
        Path primaryCredential = folder(runId).resolve("input-secret");
        ObjectNode input = manifestInput(inputs,job,settings,primaryCredential);
        if (Sources.isJdbc(input.path("kind").asText())) secrets.put(primaryCredential,source.secret());
        for (JsonNode extra : additionalInputs(job)) {
            var other = registry.need("SOURCE",Json.number(extra,"sourceId"));
            var credential = folder(runId).resolve("input-secret-" + inputs.size());
            var view = manifestInput(inputs,extra,json.read(other.payload()),credential);
            revisions.put(view.path("name").asText(),other.revision());
            if (Sources.isJdbc(view.path("kind").asText())) secrets.put(credential,other.secret());
        }
        var steps = manifest.putArray("steps");
        for (JsonNode modelId : job.path("modelIds")) {
            var model = registry.need("MODEL",modelId.asLong());
            ObjectNode spec = json.body(json.read(model.payload()));
            spec.put("version",Long.toString(model.id()) + "." + model.revision());
            steps.add(spec);
        }
        manifest.putObject("publication").put("dataset",job.path("dataset").asText())
            .put("step",job.path("publicationStep").asText());
        var runSpec = json.map().put("jobRevision",entry.revision()).put("sourceRevision",source.revision());
        if (!revisions.isEmpty()) runSpec.set("additionalRevisions",revisions);
        runSpec.putObject("options").put("end",end.toString());
        if (start != null) ((ObjectNode) runSpec.get("options")).put("start",start.toString());
        if (retry != null) {
            JsonNode previous = json.read(retry.spec());
            if (previous.path("jobRevision").asInt() != entry.revision() || previous.path("sourceRevision").asInt() != source.revision() ||
                !previous.path("additionalRevisions").equals(runSpec.path("additionalRevisions")) || !previous.path("steps").equals(steps)) throw Api.conflict("任务配置已变化，请创建新批次");
        }
        runSpec.set("steps",steps);
        runSpec.set("publication",manifest.get("publication"));

        try {
            transaction.executeWithoutResult(status -> {
                registry.lock("JOB", jobId);
                if (input.path("mode").asText().equals("INCREMENTAL")) attachWatermark(jobId, runSpec, input, window);
                runs.add(runId,jobId,retry == null ? 1 : retry.attempt() + 1,json.write(runSpec),retry == null ? null : retry.id());
            });
        } catch (DuplicateKeyException error) {
            throw Api.conflict("该任务已有运行中的批次");
        }

        try {
            Files.createDirectories(folder(runId));
            for (var credential : secrets.entrySet()) atomic(credential.getKey(),credential.getValue());
            atomic(folder(runId).resolve("job.json"),json.write(manifest));
        } catch (IOException error) {
            fail(runId,"无法写入 Spark 批次清单");
            throw Api.unavailable("无法写入 Spark 批次清单");
        }
        registry.audit(Api.requestId(),actor == null ? null : actor.id(),"WAREHOUSE_RUN","QUEUED",json.map().put("runId",runId));
        try {
            dispatch.submit(() -> submit(runId));
        } catch (RejectedExecutionException error) {
            fail(runId,"调度提交队列已满，请稍后重试此批次");
        }
        return run(runId);
    }

    private ObjectNode manifestInput(com.fasterxml.jackson.databind.node.ArrayNode inputs, JsonNode job, JsonNode settings, Path passwordFile) {
        ObjectNode input = inputs.addObject().put("name",job.path("inputName").asText())
            .put("kind",settings.path("kind").asText()).put("mode",job.path("mode").asText("FULL"));
        for (String key : List.of("schema","primaryKey","cursor","table","csvHeader","delimiter","driftPolicy")) {
            if (job.hasNonNull(key)) input.set(key,job.get(key));
        }
        String kind = input.path("kind").asText();
        if (Sources.isJdbc(kind)) {
            input.put("url",sources.jdbcUrl(settings).split("\\?",2)[0]).put("user",settings.path("username").asText());
            input.put("passwordRef",passwordFile.toString());
        } else {
            input.put("path",sources.file(settings,kind).getFileName().toString());
        }
        return input;
    }

    private void attachWatermark(long jobId, ObjectNode spec, ObjectNode input, ObjectNode window) {
        JsonNode state = json.read(runs.watermark(jobId));
        if (!state.isObject()) {
            if (window.hasNonNull("start")) throw Api.conflict("首次增量快照成功后才可以补数");
            return;
        }
        if (state.path("jobRevision").asInt() != spec.path("jobRevision").asInt() ||
            state.path("sourceRevision").asInt() != spec.path("sourceRevision").asInt() ||
            !state.path("additionalRevisions").equals(spec.path("additionalRevisions"))) {
            throw Api.conflict("增量映射或连接已变化，请创建新的采集任务以建立新水位");
        }
        String key = input.path("name").asText();
        JsonNode previous = state.path("odsTables").path(key);
        if (previous.isTextual()) input.set("previousOds",previous);
        boolean backfill = window.hasNonNull("start");
        if (!backfill && state.path("watermarks").hasNonNull(key)) input.set("watermark",state.path("watermarks").get(key));
    }

    private void submit(String runId) {
        try {
            runs.running(runId,dolphin.submit(runId));
        } catch (Api known) {
            fail(runId,known.getMessage());
        } catch (RuntimeException unexpected) {
            fail(runId,"无法提交调度实例");
        }
    }

    @Scheduled(fixedDelay = 5000)
    void observe() {
        for (Runs.Run run : runs.active()) {
            try {
                Path result = folder(run.id()).resolve("result.json");
                if (Files.isRegularFile(result) && Files.size(result) < 2000000) {
                    finish(run,json.read(Files.readString(result)));
                } else if (run.createdAt().toInstant().isBefore(Instant.now().minusSeconds(3900))) {
                    fail(run.id(),"作业在执行时限内未返回结果，请检查 DolphinScheduler 运行日志");
                } else if (run.status().equals("RUNNING") && run.schedulerTrigger() != null) {
                    Dolphin.Instance instance = dolphin.findInstance(run.schedulerTrigger());
                    if (instance != null) {
                        if (run.schedulerId() == null) runs.instance(run.id(),instance.id());
                        if (Set.of("FAILURE","STOP","KILL").contains(instance.state())) {
                            fail(run.id(),"DolphinScheduler 实例失败，Spark 没有提交批次结果");
                        }
                    }
                }
            } catch (IOException | RuntimeException error) {
                org.slf4j.LoggerFactory.getLogger(Warehouse.class).warn(
                    "Warehouse polling failed run={} type={}",run.id(),error.getClass().getSimpleName());
            }
        }
    }

    @Scheduled(fixedDelay = 15000)
    void schedules() {
        var now = Instant.now().atOffset(ZoneOffset.UTC);
        for (Records.Entry entry : registry.records().list("JOB")) {
            String cron = json.read(entry.payload()).path("schedule").asText("");
            if (cron.isBlank()) continue;
            var last = runs.latest(entry.id());
            var scheduled = CronExpression.parse(cron).next(now.minusSeconds(20));
            if (scheduled != null && !scheduled.isAfter(now) &&
                (last == null || last.createdAt().toInstant().isBefore(scheduled.toInstant()))) {
                try { start(entry.id(),json.map().put("end",scheduled.toInstant().toString()),null); }
                catch (Api ignored) { /* Active runs and invalidated configurations are guarded in start. */ }
            }
        }
    }

    private void finish(Runs.Run run, JsonNode result) {
        if (!run.id().equals(result.path("runId").asText())) {
            fail(run.id(),"作业返回了不匹配的批次编号");
            return;
        }
        if (!result.path("status").asText().equals("SUCCEEDED")) {
            fail(run.id(),"Spark 加工或质量校验失败，请查看运行日志",result);
            return;
        }
        try {
            transaction.executeWithoutResult(tx -> {
                if (runs.finish(run.id(),"SUCCEEDED",json.write(result)) == 0) return;
                JsonNode spec = json.read(run.spec());
                JsonNode existing = json.read(runs.watermark(run.jobId()));
                boolean backfill = spec.path("options").hasNonNull("start");
                String currentCutoff = result.path("sourceCutoff").asText();
                String oldCutoff = existing.path("sourceCutoff").asText();
                String cutoff = backfill && !oldCutoff.isBlank() && Instant.parse(oldCutoff).isAfter(Instant.parse(currentCutoff))
                    ? oldCutoff : currentCutoff;
                ObjectNode state = json.map().put("jobRevision",spec.path("jobRevision").asInt())
                    .put("sourceRevision",spec.path("sourceRevision").asInt())
                    .put("sourceCutoff",cutoff);
                if (spec.has("additionalRevisions")) state.set("additionalRevisions",spec.get("additionalRevisions"));
                state.set("watermarks",backfill ? existing.path("watermarks").isObject() ? existing.get("watermarks") : json.map()
                    : result.path("watermarks"));
                state.set("odsTables",result.path("odsTables"));
                publishResult(run,json.body(result).put("sourceCutoff",cutoff));
                runs.saveWatermark(run.jobId(),json.write(state));
            });
        } catch (Api error) {
            fail(run.id(),error.getMessage());
        }
        cleanup(run.id());
    }

    ObjectNode republish(long datasetId, String runId) {
        var dataset = registry.need("DATASET",datasetId);
        var run = requireRun(runId);
        if (!run.status().equals("SUCCEEDED")) throw Api.bad("只能发布质量通过的批次");
        var evidence = json.read(run.evidence());
        if (!dataset.name().equals(evidence.path("dataset").asText())) throw Api.deny("运行结果不属于此数据集");
        return transaction.execute(tx -> publishResult(run,evidence));
    }

    private ObjectNode publishResult(Runs.Run run, JsonNode evidence) {
        String dataset = Json.id(evidence,"dataset");
        String physical = Json.id(evidence,"physicalTable");
        if (!dataset.equals(json.read(run.spec()).path("publication").path("dataset").asText()) ||
            !physical.equals(physicalDataset(dataset,run.id()))) throw Api.bad("批次发布信息不一致");
        JsonNode columns = evidence.path("columns");
        if (!columns.isArray() || columns.isEmpty()) throw Api.bad("数据集字段缺失");
        for (JsonNode column : columns) {
            Json.id(column,"name");
            Json.must(column,"type",100);
        }
        var existing = registry.records().named("DATASET",dataset);
        var payload = json.body(evidence).put("runId",run.id()).put("publishedAt",Instant.now().toString())
            .put("jobId",run.jobId());
        if (existing != null && json.read(existing.payload()).path("jobId").asLong() != run.jobId()) {
            throw Api.conflict("另一任务已占用此数据集");
        }
        ObjectNode saved = registry.save("DATASET",existing == null ? null : existing.id(),dataset,payload,null);
        return registry.publish("DATASET",saved.path("id").asLong());
    }

    static String physicalDataset(String dataset, String runId) {
        try {
            String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(runId.getBytes(StandardCharsets.UTF_8)));
            return "ads_" + dataset.substring(0,Math.min(32,dataset.length())) + "_" + digest.substring(0,24);
        } catch (java.security.NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private Path folder(String id) { return config.workDir.resolve("runs").resolve(id); }

    private void atomic(Path destination, String value) throws IOException {
        Path stage = destination.resolveSibling(destination.getFileName() + ".part");
        Files.writeString(stage,value,StandardCharsets.UTF_8,java.nio.file.StandardOpenOption.CREATE_NEW);
        Files.move(stage,destination,StandardCopyOption.ATOMIC_MOVE);
    }

    private void fail(String id, String message) { fail(id,message,json.map()); }
    private void fail(String id, String message, JsonNode details) {
        ObjectNode evidence = details.isObject() ? json.body(details) : json.map();
        evidence.put("error",message);
        runs.finish(id,"FAILED",json.write(evidence));
        cleanup(id);
    }

    private void cleanup(String id) {
        try (var credentials = Files.newDirectoryStream(folder(id),"input-secret*")) {
            for (Path credential : credentials) Files.deleteIfExists(credential);
        } catch (IOException ignored) {}
    }
}
