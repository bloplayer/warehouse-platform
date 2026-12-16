package com.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ibatis.annotations.*;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Mapper
interface ChatRows {
    record Session(long id, long accountId, String title, Timestamp createdAt) {}
    record Turn(String id, String requestId, long sessionId, String question, String status, Timestamp deadline,
                String evidence, Timestamp createdAt, Timestamp finishedAt) {}
    class SessionInsert {
        private Long id;
        private final long accountId;
        private final String title;
        SessionInsert(long accountId,String title) { this.accountId=accountId; this.title=title; }
        public Long getId() { return id; }
        public void setId(Long id) { this.id=id; }
        public long getAccountId() { return accountId; }
        public String getTitle() { return title; }
    }
    String SESSION_FIELDS = "id,account_id AS accountId,title,created_at AS createdAt";
    String TURN_FIELDS = "id,request_id AS requestId,session_id AS sessionId,question,status,deadline,evidence,created_at AS createdAt,finished_at AS finishedAt";
    @Select("SELECT " + SESSION_FIELDS + " FROM chat_session WHERE account_id=#{userId} ORDER BY id DESC LIMIT 200")
    List<Session> sessions(long userId);
    @Select("SELECT " + SESSION_FIELDS + " FROM chat_session WHERE id=#{id}")
    Session session(long id);
    @Insert("INSERT INTO chat_session(account_id,title) VALUES(#{accountId},#{title})")
    @Options(useGeneratedKeys=true,keyProperty="id")
    void sessionInsert(SessionInsert row);
    @Select("SELECT " + TURN_FIELDS + " FROM (SELECT * FROM chat_turn WHERE session_id=#{id} ORDER BY created_at DESC LIMIT 100) t ORDER BY created_at")
    List<Turn> turns(long id);
    @Select("SELECT " + TURN_FIELDS + " FROM chat_turn WHERE id=#{id}")
    Turn turn(String id);
    @Select("SELECT " + TURN_FIELDS + " FROM chat_turn WHERE session_id=#{session} AND submission_key=#{key}")
    Turn submission(@Param("session") long session,@Param("key") String key);
    @Select("SELECT " + TURN_FIELDS + " FROM chat_turn WHERE session_id=#{session} AND status IN ('SUCCESS','CLARIFY','NO_DATA') ORDER BY created_at DESC LIMIT 1")
    Turn previous(long session);
    @Insert("INSERT INTO chat_turn(id,request_id,session_id,submission_key,question,status,deadline) VALUES(#{id},#{id},#{session},#{key},#{question},'QUEUED',#{deadline})")
    void add(@Param("id") String id,@Param("session") long session,@Param("key") String key,
             @Param("question") String question,@Param("deadline") Timestamp deadline);
    @Update("UPDATE chat_turn SET status='RUNNING' WHERE id=#{id} AND status='QUEUED'")
    int running(String id);
    @Update("UPDATE chat_turn SET status=#{status},evidence=#{evidence},finished_at=CURRENT_TIMESTAMP(6) WHERE id=#{id} AND status IN ('QUEUED','RUNNING')")
    int finish(@Param("id") String id,@Param("status") String status,@Param("evidence") String evidence);
    @Update("UPDATE chat_turn SET status='TIMEOUT',finished_at=CURRENT_TIMESTAMP(6) WHERE status IN ('QUEUED','RUNNING') AND deadline<CURRENT_TIMESTAMP(6)")
    void expire();
}

@Service
class Conversations {
    private static final Set<String> TERMINAL = Set.of("SUCCESS","NO_DATA","CLARIFY","NO_PUBLISHED","MODEL_ERROR","QUERY_ERROR","TIMEOUT","DENIED");
    private static final int MAX_TOOL_CALLS = 12;

    private static class Active {
        final Actor actor;
        final String token;
        final Doris.Control control;
        final long started = System.nanoTime();
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger queries = new AtomicInteger();
        final java.util.concurrent.atomic.AtomicBoolean querying = new java.util.concurrent.atomic.AtomicBoolean();
        volatile Future<?> task;
        volatile ObjectNode result;
        Active(Actor actor, String token, Instant deadline) {
            this.actor=actor; this.token=token; this.control=new Doris.Control(deadline);
        }
    }

    private final ChatRows chats;
    private final Accounts accounts;
    private final Registry registry;
    private final Metrics metrics;
    private final Doris doris;
    private final AiClient ai;
    private final ConfigurationValues configuration;
    private final Json json;
    private final Map<String,Active> active = new ConcurrentHashMap<>();
    private final ThreadPoolExecutor workflows = new ThreadPoolExecutor(6,6,0,TimeUnit.SECONDS,
        new ArrayBlockingQueue<>(12),new ThreadPoolExecutor.AbortPolicy());
    private final ExecutorService stop = Executors.newFixedThreadPool(2);

    Conversations(ChatRows chats, Accounts accounts, Registry registry, Metrics metrics, Doris doris,
                  AiClient ai, ConfigurationValues configuration, Json json) {
        this.chats=chats; this.accounts=accounts; this.registry=registry; this.metrics=metrics;
        this.doris=doris; this.ai=ai; this.configuration=configuration; this.json=json;
    }

    @jakarta.annotation.PreDestroy void close() {
        active.values().forEach(item -> item.control.cancelled.set(true));
        workflows.shutdownNow();
        stop.shutdownNow();
    }

    List<ChatRows.Session> sessions(Actor actor) { return chats.sessions(actor.id()); }

    ChatRows.Session session(Actor actor, JsonNode body) {
        String title = body.path("title").asText("").strip();
        if (title.length() > 150) throw Api.bad("会话标题过长");
        var inserted = new ChatRows.SessionInsert(actor.id(),title.isBlank() ? "新对话" : title);
        chats.sessionInsert(inserted);
        return chats.session(inserted.getId());
    }

    private ChatRows.Session own(Actor actor,long id) {
        ChatRows.Session session = chats.session(id);
        if (session == null || session.accountId() != actor.id()) throw Api.missing("会话不存在");
        return session;
    }

    private ChatRows.Turn own(Actor actor,String id) {
        if (id.length() != 36) throw Api.missing("问数记录不存在");
        ChatRows.Turn turn = chats.turn(id);
        if (turn == null) throw Api.missing("问数记录不存在");
        own(actor,turn.sessionId());
        return turn;
    }

    List<ObjectNode> turns(Actor actor,long id) {
        own(actor,id);
        return chats.turns(id).stream().map(turn -> view(turn,actor)).toList();
    }

    ObjectNode turn(Actor actor,String id) { return view(own(actor,id),actor); }

    ObjectNode ask(Actor actor,long session,JsonNode body) {
        own(actor,session);
        String question = Json.must(body,"question",2000);
        String submission = body.hasNonNull("submissionKey") ? Json.must(body,"submissionKey",100) : null;
        if (submission != null) {
            var previous = chats.submission(session,submission);
            if (previous != null) return repeat(actor,previous,question);
        }

        String requestId = UUID.randomUUID().toString();
        Instant deadline = Instant.now().plusSeconds(46);
        var previous = chats.previous(session);
        var context = previous == null ? json.mapper.nullNode() : view(previous,actor).path("context");
        try {
            chats.add(requestId,session,submission,question,Timestamp.from(deadline));
        } catch (DuplicateKeyException error) {
            var existing = submission == null ? null : chats.submission(session,submission);
            if (existing == null) throw Api.conflict("无法创建重复任务");
            return repeat(actor,existing,question);
        }
        Active execution = new Active(actor,configuration.token(),deadline);
        active.put(requestId,execution);
        try {
            execution.task = workflows.submit(() -> work(requestId,question,context,execution));
        } catch (RejectedExecutionException error) {
            finish(requestId,execution,"QUERY_ERROR",json.map().put("answer","系统正在处理较多请求，请稍后重试"));
            active.remove(requestId,execution);
        }
        return turn(actor,requestId);
    }

    private ObjectNode repeat(Actor actor,ChatRows.Turn turn,String question) {
        if (!turn.question().equals(question)) throw Api.conflict("重复提交编号绑定的是不同问题");
        return view(turn,actor);
    }

    private void work(String id,String question,JsonNode context,Active execution) {
        try {
            if (chats.running(id) == 0) return;
            execution.control.check();
            var payload = json.map().put("request_id",id).put("deadline",execution.control.deadline.toString())
                .put("question",question).put("tool_token",execution.token);
            if (context.isObject()) payload.set("context",context);
            payload.set("model",ai.current());
            var response = json.body(ai.send("/internal/workflow",payload,Duration.ofSeconds(45)));
            execution.control.check();
            String status = response.path("status").asText();
            if (!id.equals(response.path("request_id").asText()) || !TERMINAL.contains(status)) {
                throw Api.unavailable("问数服务响应协议不匹配");
            }
            ObjectNode evidence = json.map().put("answer",bounded(response.path("answer").asText(),12000));
            if (response.path("clarification").isTextual()) evidence.put("clarification",bounded(response.path("clarification").asText(),2000));
            if (response.path("steps").isArray() && response.path("steps").size() <= 20) evidence.set("steps",response.get("steps"));
            if (response.path("resolved_context").isObject()) evidence.set("context",response.get("resolved_context"));
            if (status.equals("SUCCESS") || status.equals("NO_DATA")) {
                if (execution.result == null || !status.equals(execution.result.path("status").asText())) {
                    throw Api.unavailable("问数服务结果缺少可核验的数据库证据");
                }
                evidence.set("result",execution.result);
            }
            finish(id,execution,status,evidence);
        } catch (Api error) {
            finish(id,execution,error.code.equals("TIMEOUT") ? "TIMEOUT" : "MODEL_ERROR",json.map().put("answer",error.getMessage()));
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            finish(id,execution,"CANCELLED",json.map().put("answer","任务已取消"));
        } catch (RuntimeException error) {
            finish(id,execution,"QUERY_ERROR",json.map().put("answer","问数处理失败，请提供请求编号排查"));
        } finally {
            active.remove(id,execution);
        }
    }

    private void finish(String id,Active execution,String status,ObjectNode evidence) {
        if (chats.finish(id,status,json.write(evidence)) != 0) {
            registry.audit(id,execution.actor.id(),"QUESTION",status,json.map()
                .put("calls",execution.calls.get()).put("rows",evidence.path("result").path("row_count").asInt())
                .put("durationMs",TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - execution.started))
                .put("datasetId",evidence.path("result").path("dataset_id").asLong()));
        }
    }

    ObjectNode cancel(Actor actor,String id) {
        own(actor,id);
        Active job = active.get(id);
        if (chats.finish(id,"CANCELLED",json.write(json.map().put("answer","任务已取消"))) != 0) {
            if (job != null) {
                job.control.cancelled.set(true);
                if (job.task != null) job.task.cancel(true);
                stop.submit(job.control::stop);
                active.remove(id,job);
            }
            registry.audit(id,actor.id(),"QUESTION","CANCELLED",json.map());
        }
        return turn(actor,id);
    }

    @Scheduled(fixedDelay=5000)
    void sweep() {
        chats.expire();
        Instant now = Instant.now();
        active.forEach((id,job) -> {
            if (job.control.deadline.isBefore(now)) {
                job.control.cancelled.set(true);
                if (job.task != null) job.task.cancel(true);
                stop.submit(job.control::stop);
                active.remove(id,job);
            }
        });
    }

    ObjectNode tool(String type,String service,String bearer,JsonNode body) throws InterruptedException {
        if (!ConfigurationValues.matches(configuration.serviceKey,service)) throw Api.deny("内部服务认证失败");
        String id = Json.must(body,"request_id",36);
        Active job = active.get(id);
        if (job == null || !ConfigurationValues.matches("Bearer " + job.token,bearer)) throw Api.deny("内部任务凭据已失效");
        job.control.check();
        Accounts.Account account = accounts.get(job.actor.id());
        if (account == null || !account.enabled()) throw Api.deny("当前用户已停用");
        if (job.calls.incrementAndGet() > MAX_TOOL_CALLS) throw Api.deny("内部工具调用次数超出限制");
        long started = System.nanoTime();
        ObjectNode result = switch (type) {
            case "metadata" -> metrics.metadata(account.actor());
            case "metrics" -> metrics.knowledge(account.actor());
            case "query" -> execute(job,account.actor(),body);
            default -> throw Api.missing("工具不存在");
        };
        registry.audit(id,account.id(),"TOOL_" + type.toUpperCase(java.util.Locale.ROOT),
            result.path("status").asText("SUCCESS"),json.map().put("rows",result.path("row_count").asInt())
                .put("datasetId",result.path("dataset_id").asLong()).put("errorCode",result.path("error_code").asText())
                .put("durationMs",TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)));
        return result;
    }

    private ObjectNode execute(Active job,Actor actor,JsonNode body) throws InterruptedException {
        if (!job.querying.compareAndSet(false,true)) return doris.error("DENIED","QUERY_LIMIT","已存在进行中的查询调用");
        try {
            return executeExclusive(job,actor,body);
        } finally {
            job.querying.set(false);
        }
    }

    private ObjectNode executeExclusive(Active job,Actor actor,JsonNode body) throws InterruptedException {
        if (job.queries.incrementAndGet() > 2 || job.result != null && !job.result.path("repairable").asBoolean()) {
            return doris.error("DENIED","QUERY_LIMIT","已达到此请求的只读查询上限");
        }
        ObjectNode result;
        try {
            Metrics.Plan plan = metrics.compile(actor,body);
            result = doris.execute(plan,job.control);
            if (!registry.canRead(actor,plan.datasetId())) result = doris.error("DENIED","DENIED","当前授权已撤销");
        } catch (Api error) {
            String state = switch (error.status) {
                case FORBIDDEN -> "DENIED";
                case GATEWAY_TIMEOUT -> "TIMEOUT";
                case NOT_FOUND -> "NO_PUBLISHED";
                default -> "QUERY_ERROR";
            };
            result = doris.error(state,error.code,error.getMessage());
        }
        job.result = result;
        return result;
    }

    private ObjectNode view(ChatRows.Turn turn,Actor actor) {
        var record = json.map().put("id",turn.id()).put("request_id",turn.requestId()).put("status",turn.status())
            .put("question",turn.question()).put("created_at",turn.createdAt().toInstant().toString());
        if (turn.finishedAt() != null) record.put("finished_at",turn.finishedAt().toInstant().toString());
        JsonNode evidence = json.read(turn.evidence());
        long dataset = evidence.path("result").path("dataset_id").asLong(evidence.path("context").path("source_id").asLong());
        if (dataset > 0 && !registry.canRead(actor,dataset)) {
            return record.put("status","DENIED").put("answer","该历史结果的当前访问权限已撤销");
        }
        if (evidence.isObject()) record.setAll((ObjectNode) evidence);
        if (turn.status().equals("TIMEOUT") && !record.has("answer")) record.put("answer","问数工作流超过截止时间");
        return record;
    }

    String csv(Actor actor,String id) {
        JsonNode turn = turn(actor,id);
        if (turn.path("status").asText().equals("DENIED")) throw Api.deny("没有当前结果的访问权限");
        JsonNode result = turn.path("result");
        if (!result.isObject()) throw Api.missing("当前轮次没有可导出的结果");
        StringBuilder out = new StringBuilder("\uFEFF");
        List<String> header = new java.util.ArrayList<>();
        result.path("columns").forEach(column -> header.add(csvCell(column.path("name").asText(),true)));
        out.append(String.join(",",header)).append("\r\n");
        for (JsonNode row : result.path("rows")) {
            List<String> values = new java.util.ArrayList<>();
            row.forEach(cell -> values.add(csvCell(cell.isNull() ? "" : cell.asText(),cell.isTextual())));
            out.append(String.join(",",values)).append("\r\n");
        }
        return out.toString();
    }

    static String csvCell(String source,boolean untrustedText) {
        String clean = source.stripLeading();
        if (untrustedText && (!clean.isEmpty() && "=+-@".indexOf(clean.charAt(0)) >= 0 ||
            source.startsWith("\t") || source.startsWith("\r") || source.startsWith("\n"))) source = "'" + source;
        return "\"" + source.replace("\"","\"\"") + "\"";
    }

    private static String bounded(String text,int max) { return text.substring(0,Math.min(max,text.length())); }
}
