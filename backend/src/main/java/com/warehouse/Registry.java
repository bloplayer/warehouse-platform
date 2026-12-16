package com.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.sql.Timestamp;
import java.util.List;
import org.apache.ibatis.annotations.*;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Mapper
interface Records {
    record Entry(long id, String kind, String name, String payload, String secret, int revision, Integer publishedRevision) {}
    record Version(long id, int revision, String payload, Timestamp createdAt) {}
    String FIELDS = "id,kind,name,payload,secret,revision,published_revision AS publishedRevision";
    @Select("SELECT " + FIELDS + " FROM registry WHERE kind=#{kind} ORDER BY id")
    List<Entry> list(String kind);
    @Select("SELECT " + FIELDS + " FROM registry WHERE id=#{id}")
    Entry find(long id);
    @Select("SELECT " + FIELDS + " FROM registry WHERE kind=#{kind} AND name=#{name}")
    Entry named(@Param("kind") String kind, @Param("name") String name);
    @Select("SELECT " + FIELDS + " FROM registry WHERE id=#{id} FOR UPDATE")
    Entry lock(long id);
    @Insert("INSERT INTO registry(kind,name,payload,secret) VALUES(#{kind},#{name},#{payload},#{secret})")
    void add(@Param("kind") String kind, @Param("name") String name, @Param("payload") String payload,
             @Param("secret") String secret);
    @Update("UPDATE registry SET name=#{name},payload=#{payload},secret=COALESCE(#{secret},secret),revision=revision+1 WHERE id=#{id}")
    void update(@Param("id") long id, @Param("name") String name, @Param("payload") String payload,
                @Param("secret") String secret);
    @Insert("INSERT INTO registry_version(id,revision,payload) VALUES(#{id},#{revision},#{payload})")
    void snapshot(@Param("id") long id, @Param("revision") int revision, @Param("payload") String payload);
    @Select("SELECT id,revision,payload,created_at AS createdAt FROM registry_version WHERE id=#{id} ORDER BY revision DESC")
    List<Version> versions(long id);
    @Select("SELECT id,revision,payload,created_at AS createdAt FROM registry_version WHERE id=#{id} AND revision=#{revision}")
    Version version(@Param("id") long id, @Param("revision") int revision);
    @Update("UPDATE registry SET published_revision=#{revision} WHERE id=#{id}")
    void markPublished(@Param("id") long id, @Param("revision") int revision);
    @Select("SELECT dataset_id FROM dataset_grant WHERE account_id=#{userId} ORDER BY dataset_id")
    List<Long> grants(long userId);
    @Select("SELECT EXISTS(SELECT 1 FROM dataset_grant WHERE account_id=#{userId} AND dataset_id=#{datasetId})")
    boolean granted(@Param("userId") long userId, @Param("datasetId") long datasetId);
    @Delete("DELETE FROM dataset_grant WHERE account_id=#{userId}")
    void clearGrants(long userId);
    @Insert("INSERT INTO dataset_grant(account_id,dataset_id) VALUES(#{userId},#{datasetId})")
    void grant(@Param("userId") long userId, @Param("datasetId") long datasetId);
    @Select("SELECT EXISTS(SELECT 1 FROM dataset_grant)")
    boolean anyGrant();

    record Audit(long id, String requestId, Long accountId, String action, String status, String detail, Timestamp createdAt) {}
    @Insert("INSERT INTO platform_audit(request_id,account_id,action,status,detail) VALUES(#{requestId},#{accountId},#{action},#{status},#{detail})")
    void audit(@Param("requestId") String requestId, @Param("accountId") Long accountId, @Param("action") String action,
               @Param("status") String status, @Param("detail") String detail);
    @Select("SELECT id,request_id AS requestId,account_id AS accountId,action,status,detail,created_at AS createdAt FROM platform_audit ORDER BY id DESC LIMIT 300")
    List<Audit> audits();
}

@Service
class Registry {
    final Records records;
    final Json json;

    Registry(Records records, Json json) {
        this.records = records;
        this.json = json;
    }

    Records records() { return records; }

    Records.Entry need(String kind, long id) { return check(records.find(id), kind); }
    Records.Entry lock(String kind, long id) { return check(records.lock(id), kind); }
    private Records.Entry check(Records.Entry entry, String kind) {
        if (entry == null || !entry.kind().equals(kind)) throw Api.missing("配置项不存在");
        return entry;
    }

    List<ObjectNode> list(String kind) { return records.list(kind).stream().map(this::view).toList(); }

    ObjectNode view(Records.Entry entry) {
        ObjectNode data = json.body(json.read(entry.payload()));
        data.put("id", entry.id());
        data.put("name", entry.name());
        data.put("revision", entry.revision());
        if (entry.publishedRevision() != null) data.put("publishedRevision", entry.publishedRevision());
        if (entry.secret() != null) data.put("hasSecret", true);
        return data;
    }

    @Transactional
    public ObjectNode save(String kind, Long id, String name, ObjectNode data, String encryptedSecret) {
        String payload = json.write(data);
        Records.Entry entry;
        try {
            if (id == null) {
                records.add(kind, name, payload, encryptedSecret);
                entry = records.named(kind, name);
            } else {
                lock(kind, id);
                records.update(id, name, payload, encryptedSecret);
                entry = records.find(id);
            }
        } catch (DuplicateKeyException error) {
            throw Api.conflict("该名称已存在");
        }
        records.snapshot(entry.id(), entry.revision(), payload);
        return view(entry);
    }

    @Transactional
    public ObjectNode publish(String kind, long id) {
        Records.Entry entry = lock(kind, id);
        records.markPublished(id, entry.revision());
        return view(records.find(id));
    }

    ObjectNode published(Records.Entry entry) {
        if (entry.publishedRevision() == null) throw Api.missing("配置尚未发布");
        return versionView(records.version(entry.id(), entry.publishedRevision()));
    }

    List<ObjectNode> versions(String kind, long id) {
        need(kind, id);
        return records.versions(id).stream().map(this::versionView).toList();
    }

    private ObjectNode versionView(Records.Version version) {
        return json.body(json.read(version.payload())).put("id", version.id())
            .put("revision", version.revision()).put("createdAt", version.createdAt().toInstant().toString());
    }

    boolean canRead(Actor user, long dataset) {
        Records.Entry entry = records.find(dataset);
        return entry != null && entry.kind().equals("DATASET") && entry.publishedRevision() != null &&
            (user.admin() || records.granted(user.id(), dataset));
    }

    void audit(String id, Long user, String action, String status, JsonNode detail) {
        records.audit(id, user, action, status, json.write(detail));
    }

    @Transactional
    public void replaceGrants(long user, List<Long> datasets) {
        for (long id : datasets) {
            Records.Entry dataset = need("DATASET", id);
            if (dataset.publishedRevision() == null) throw Api.bad("只能授权已发布的数据集");
        }
        records.clearGrants(user);
        for (long dataset : datasets) records.grant(user, dataset);
    }
}
