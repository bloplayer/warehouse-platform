package com.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Timestamp;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@EnabledIfEnvironmentVariable(named="WAREHOUSE_IT_DB_URL",matches="jdbc:mysql:.*")
@SpringBootTest
@AutoConfigureMockMvc
class PlatformIT {
    private static final String TOKEN="test-only-bootstrap-token-1234567890";
    private static final String PASSWORD="test-only-password-1234";
    @Autowired MockMvc mvc;
    @Autowired Json json;
    @Autowired Registry registry;
    @Autowired ChatRows chats;

    @DynamicPropertySource
    static void settings(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",() -> System.getenv("WAREHOUSE_IT_DB_URL"));
        registry.add("spring.datasource.username",() -> System.getenv().getOrDefault("WAREHOUSE_IT_DB_USER","root"));
        registry.add("spring.datasource.password",() -> System.getenv().getOrDefault("WAREHOUSE_IT_DB_PASSWORD",""));
        registry.add("warehouse.master-key",() -> java.util.Base64.getEncoder().encodeToString(new byte[32]));
        registry.add("warehouse.bootstrap-token",() -> TOKEN);
        registry.add("warehouse.service-key",() -> "test-only-service-key-123456789012345");
        registry.add("warehouse.source-targets",() -> System.getenv().getOrDefault("WAREHOUSE_IT_SOURCE_TARGETS",""));
    }

    @Test void migratesAndEnforcesBootstrapPermissionsAndHistoricalRevocation() throws Exception {
        mvc.perform(get("/api/auth/bootstrap")).andExpect(status().isOk()).andExpect(jsonPath("$.initialized").value(false));
        mvc.perform(post("/api/auth/bootstrap").with(csrf()).contentType("application/json")
            .content(credentials("admin").put("token","wrong").toString())).andExpect(status().isForbidden());
        mvc.perform(post("/api/auth/bootstrap").with(csrf()).contentType("application/json")
            .content(credentials("admin").put("token",TOKEN).toString())).andExpect(status().isOk());
        mvc.perform(post("/api/auth/bootstrap").with(csrf()).contentType("application/json")
            .content(credentials("admin").put("token",TOKEN).toString())).andExpect(status().isConflict());
        MockHttpSession admin = login("admin");
        mvc.perform(get("/api/admin/setup").session(admin)).andExpect(status().isOk()).andExpect(jsonPath("$.published").value(false));

        var userResponse = mvc.perform(post("/api/admin/users").session(admin).with(csrf()).contentType("application/json")
            .content(credentials("reader").put("role","USER").toString())).andExpect(status().isOk()).andReturn();
        long user = json.read(userResponse.getResponse().getContentAsString()).path("id").asLong();
        MockHttpSession reader = login("reader");
        mvc.perform(get("/api/admin/datasets").session(reader)).andExpect(status().isForbidden());

        var fixture = json.map().put("physicalTable","ads_fixture_v1").put("sourceCutoff","2025-07-01T00:00:00Z");
        fixture.putArray("columns").addObject().put("name","amount").put("type","DECIMAL(12,2)");
        long dataset = registry.save("DATASET",null,"fixture",fixture,null).path("id").asLong();
        registry.publish("DATASET",dataset);
        String grant = "{\"datasetIds\":[" + dataset + "]}";
        mvc.perform(put("/api/admin/users/{id}/grants",user).session(admin).with(csrf()).contentType("application/json")
            .content(grant)).andExpect(status().isOk());

        var sessionResponse = mvc.perform(post("/api/sessions").session(reader).with(csrf()).contentType("application/json")
            .content("{\"title\":\"测试\"}")).andExpect(status().isOk()).andReturn();
        long session = json.read(sessionResponse.getResponse().getContentAsString()).path("id").asLong();
        String turn = java.util.UUID.randomUUID().toString();
        chats.add(turn,session,"fixture-turn","基准查询",Timestamp.from(Instant.now().plusSeconds(20)));
        var evidence = json.map().put("answer","基准验证");
        var result = evidence.putObject("result").put("dataset_id",dataset).put("row_count",1);
        result.putArray("columns").addObject().put("name","amount").put("type","DECIMAL");
        result.putArray("rows").addArray().add(new java.math.BigDecimal("35.75"));
        chats.finish(turn,"SUCCESS",evidence.toString());
        mvc.perform(get("/api/turns/{id}",turn).session(reader)).andExpect(status().isOk()).andExpect(jsonPath("$.result.rows[0][0]").value(35.75));
        mvc.perform(get("/api/turns/{id}/csv",turn).session(reader)).andExpect(status().isOk())
            .andExpect(content().string(org.hamcrest.Matchers.containsString("35.75")));
        mvc.perform(get("/api/sessions/{id}/turns",session).session(admin)).andExpect(status().isNotFound());
        mvc.perform(put("/api/admin/users/{id}/grants",user).session(admin).with(csrf()).contentType("application/json")
            .content("{\"datasetIds\":[]}")).andExpect(status().isOk());
        mvc.perform(get("/api/turns/{id}",turn).session(reader)).andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("DENIED")).andExpect(jsonPath("$.result").doesNotExist());
        mvc.perform(get("/api/turns/{id}/csv",turn).session(reader)).andExpect(status().isForbidden());
        mvc.perform(post("/internal/tools/metadata").contentType("application/json").content("{}")).andExpect(status().isForbidden());

        String sourcePort = System.getenv("WAREHOUSE_IT_SOURCE_PORT");
        if (sourcePort != null) {
            String source = "{\"name\":\"fixture source\",\"kind\":\"MYSQL\",\"host\":\"127.0.0.1\",\"port\":" + sourcePort +
                ",\"username\":\"fixture_reader\",\"password\":\"only-isolated-test-password\",\"database\":\"fixture_observations\"}";
            var response = mvc.perform(post("/api/admin/sources").session(admin).with(csrf()).contentType("application/json")
                .content(source)).andExpect(status().isOk()).andExpect(jsonPath("$.password").doesNotExist()).andReturn();
            JsonNode sourceItem = json.read(response.getResponse().getContentAsString());
            mvc.perform(post("/api/admin/sources/{id}/test",sourceItem.path("id").asLong()).session(admin).with(csrf()))
                .andExpect(status().isOk()).andExpect(jsonPath("$.status").value("SUCCESS"));
            mvc.perform(get("/api/admin/sources/{id}/tables",sourceItem.path("id").asLong()).session(admin)
                .param("table","fixture_observations.sample_record"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.rows.length()").value(6));
        }

        String pgPort = System.getenv("WAREHOUSE_IT_PG_PORT");
        if (pgPort != null) verifyPostgres(admin,pgPort);

        mvc.perform(patch("/api/admin/users/{id}",user).session(admin).with(csrf()).contentType("application/json")
            .content("{\"enabled\":false}")).andExpect(status().isOk());
        mvc.perform(get("/api/auth/me").session(reader)).andExpect(status().isUnauthorized());
    }

    private void verifyPostgres(MockHttpSession admin,String port) throws Exception {
        String url = "jdbc:postgresql://127.0.0.1:" + port + "/postgres";
        try (var connection = java.sql.DriverManager.getConnection(url,"postgres","");
             var statement = connection.createStatement()) {
            try (var result = statement.executeQuery("SELECT to_regclass('conservation.reservation') IS NOT NULL")) {
                result.next();
                if (!result.getBoolean(1)) {
                    statement.execute(java.nio.file.Files.readString(java.nio.file.Path.of("../tests/postgres/source.sql")));
                }
            }
        }
        try (var connection = java.sql.DriverManager.getConnection(url,"fixture_reader","only-isolated-test-password");
             var statement = connection.createStatement();
             var result = statement.executeQuery(java.nio.file.Files.readString(java.nio.file.Path.of("../tests/postgres/baseline.sql")))) {
            var values = new java.util.HashMap<String,Long>();
            while (result.next()) values.put(result.getString(1),result.getLong(2));
            assertEquals(java.util.Map.of("北坡",30L,"谷地",7L),values);
        }
        var definition = json.map().put("name","fixture postgres").put("kind","POSTGRESQL").put("host","127.0.0.1")
            .put("port",Integer.parseInt(port)).put("username","fixture_reader").put("password","only-isolated-test-password")
            .put("database","postgres").put("schema","conservation");
        var response = mvc.perform(post("/api/admin/sources").session(admin).with(csrf()).contentType("application/json")
            .content(definition.toString())).andExpect(status().isOk()).andReturn();
        long id = json.read(response.getResponse().getContentAsString()).path("id").asLong();
        mvc.perform(post("/api/admin/sources/{id}/test",id).session(admin).with(csrf()))
            .andExpect(status().isOk()).andExpect(jsonPath("$.status").value("SUCCESS"));
        mvc.perform(get("/api/admin/sources/{id}/tables",id).session(admin).param("table","conservation.reservation"))
            .andExpect(status().isOk()).andExpect(jsonPath("$.rows.length()").value(5));
    }

    private MockHttpSession login(String username) throws Exception {
        return (MockHttpSession) mvc.perform(post("/api/auth/login").with(csrf()).contentType("application/json")
            .content(credentials(username).toString())).andExpect(status().isOk()).andReturn().getRequest().getSession(false);
    }
    private com.fasterxml.jackson.databind.node.ObjectNode credentials(String username) {
        return json.map().put("username",username).put("password",PASSWORD);
    }
}
