package com.warehouse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

@Service
class Sources {
    private final Registry registry;
    private final Json json;
    private final ConfigurationValues config;

    Sources(Registry registry, Json json, ConfigurationValues config) {
        this.registry = registry;
        this.json = json;
        this.config = config;
    }

    ObjectNode save(Long id, JsonNode body) {
        ObjectNode data = json.body(body);
        String name = Json.must(data, "name", 100);
        String kind = Json.must(data, "kind", 16);
        String secret = null;
        var supplied = data.remove("password");
        if (isJdbc(kind)) {
            String host = Json.must(data, "host", 253);
            int port = data.path("port").asInt(kind.equals("MYSQL") ? 3306 : 5432);
            config.requireSource(host, port);
            data.put("port", port);
            if (!Json.must(data, "database", 100).matches("[a-zA-Z0-9_]+")) throw Api.bad("数据库名格式无效");
            Json.must(data, "username", 128);
            if (supplied != null && !supplied.isNull() && !supplied.asText().isEmpty()) {
                if (!supplied.isTextual() || supplied.textValue().length() > 2048) throw Api.bad("采集密码格式无效");
                secret = config.encrypt(supplied.textValue());
            }
            if (secret == null && (id == null || registry.need("SOURCE", id).secret() == null)) {
                throw Api.bad("请输入采集账号密码");
            }
        } else if (List.of("CSV", "PARQUET").contains(kind)) {
            file(data, kind);
        } else {
            throw Api.bad("不支持的数据源类型");
        }
        return registry.save("SOURCE", id, name,
            data.retain("name","kind","host","port","database","schema","username","fileId"), secret);
    }

    static boolean isJdbc(String kind) { return List.of("MYSQL", "POSTGRESQL").contains(kind); }

    String jdbcUrl(JsonNode data) {
        String kind = data.path("kind").asText();
        String host = Json.must(data, "host", 253);
        int port = data.path("port").asInt();
        config.requireSource(host, port);
        String database = Json.must(data, "database", 100);
        if (!database.matches("[a-zA-Z0-9_]+")) throw Api.bad("数据库名格式无效");
        if (kind.equals("MYSQL")) {
            return "jdbc:mysql://" + host + ":" + port + "/" + database +
                "?connectTimeout=4000&socketTimeout=15000&connectionTimeZone=UTC&allowMultiQueries=false";
        }
        return "jdbc:postgresql://" + host + ":" + port + "/" + database + "?connectTimeout=4&socketTimeout=15";
    }

    Connection connect(Records.Entry entry, JsonNode data) throws SQLException {
        Connection connection = DriverManager.getConnection(jdbcUrl(data),
            data.path("username").asText(), config.decrypt(entry.secret()));
        try {
            connection.setReadOnly(true);
            return connection;
        } catch (SQLException error) {
            connection.close();
            throw error;
        }
    }

    Map<String, Object> test(long id) {
        Records.Entry entry = registry.need("SOURCE", id);
        JsonNode data = json.read(entry.payload());
        String kind = data.path("kind").asText();
        if (!isJdbc(kind)) {
            file(data, kind);
            return Map.of("status", "SUCCESS", "message", "文件已就绪");
        }
        try (Connection connection = connect(entry, data)) {
            if (!connection.isValid(4)) throw Api.unavailable("数据源连接无效");
            return Map.of("status", "SUCCESS", "message", "数据源连接成功");
        } catch (SQLException error) {
            throw Api.unavailable("数据源连接失败，请检查网络、数据库名和采集账号");
        }
    }

    private record Table(String schema, String name, String type) {}
    private record Column(String name, String type, boolean nullable, String description) {}

    Object tables(long id, String selected) {
        Records.Entry entry = registry.need("SOURCE", id);
        JsonNode data = json.read(entry.payload());
        String kind = data.path("kind").asText();
        if (!isJdbc(kind)) return filePreview(data, kind);
        String database = data.path("database").asText();
        String schema = data.path("schema").asText("public");
        boolean mysql = kind.equals("MYSQL");
        try (Connection connection = connect(entry, data)) {
            DatabaseMetaData meta = connection.getMetaData();
            List<Table> visible = new ArrayList<>();
            try (ResultSet rows = meta.getTables(mysql ? database : null, mysql ? null : schema, "%",
                                                  new String[]{"TABLE", "VIEW"})) {
                while (rows.next() && visible.size() < 500) {
                    visible.add(new Table(mysql ? database : rows.getString("TABLE_SCHEM"),
                        rows.getString("TABLE_NAME"), rows.getString("TABLE_TYPE")));
                }
            }
            if (selected == null || selected.isBlank()) return Map.of("tables", visible);
            Table table = visible.stream().filter(item -> selected.equals(item.schema() + "." + item.name()) ||
                selected.equals(item.name())).findFirst().orElseThrow(() -> Api.missing("未发现该表"));
            String quote = mysql ? "`" : "\"";
            String sql = "SELECT * FROM " + quoted(table.schema(), quote) + "." + quoted(table.name(), quote) + " LIMIT 20";
            List<Column> columns = new ArrayList<>();
            List<List<Object>> preview = new ArrayList<>();
            List<String> primaryKey = new ArrayList<>();
            try (ResultSet keys = meta.getPrimaryKeys(mysql ? database : null, mysql ? null : schema, table.name())) {
                while (keys.next()) primaryKey.add(keys.getString("COLUMN_NAME"));
            }
            try (Statement statement = connection.createStatement()) {
                statement.setQueryTimeout(5);
                try (ResultSet rows = statement.executeQuery(sql)) {
                    ResultSetMetaData metadata = rows.getMetaData();
                    int count = Math.min(metadata.getColumnCount(), 150);
                    for (int column = 1; column <= count; column++) {
                        columns.add(new Column(metadata.getColumnLabel(column), metadata.getColumnTypeName(column),
                            metadata.isNullable(column) != ResultSetMetaData.columnNoNulls, ""));
                    }
                    while (rows.next()) {
                        List<Object> row = new ArrayList<>(count);
                        for (int column = 1; column <= count; column++) {
                            String value = rows.getString(column);
                            row.add(value == null ? null : value.substring(0, Math.min(value.length(), 200)));
                        }
                        preview.add(row);
                    }
                }
            }
            return Map.of("columns", columns, "rows", preview, "primaryKey", primaryKey, "table", table);
        } catch (SQLException error) {
            throw Api.unavailable("无法读取库表结构或预览，请检查采集账号的权限");
        }
    }

    private String quoted(String value, String quote) { return quote + value.replace(quote, quote + quote) + quote; }

    Map<String, String> upload(MultipartFile file) {
        String original = file.getOriginalFilename();
        if (original == null || !original.toLowerCase(Locale.ROOT).matches(".*\\.(csv|parquet)$") || file.isEmpty()) {
            throw Api.bad("请选择有效的 CSV 或 Parquet 文件");
        }
        String id = UUID.randomUUID() + original.substring(original.lastIndexOf('.')).toLowerCase(Locale.ROOT);
        Path root = config.workDir.resolve("uploads");
        Path temporary = root.resolve(id + ".part");
        try {
            Files.createDirectories(root);
            try (var input = file.getInputStream()) {
                Files.copy(input, temporary);
            }
            if (id.endsWith(".parquet")) {
                try (var input = Files.newInputStream(temporary)) {
                    if (!java.util.Arrays.equals(input.readNBytes(4), "PAR1".getBytes(StandardCharsets.US_ASCII))) {
                        throw Api.bad("文件不符合 Parquet 格式");
                    }
                }
            }
            Files.move(temporary, root.resolve(id), StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException error) {
            throw Api.unavailable("无法保存上传文件");
        } finally {
            try { Files.deleteIfExists(temporary); } catch (IOException ignored) {}
        }
        return Map.of("fileId", id);
    }

    Path file(JsonNode data, String kind) {
        String name = Json.must(data, "fileId", 50);
        String extension = kind.equals("CSV") ? "csv" : "parquet";
        if (!name.matches("[0-9a-f-]{36}\\." + extension)) throw Api.bad("文件编号格式无效");
        Path path = config.workDir.resolve("uploads").resolve(name);
        if (!Files.isRegularFile(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) throw Api.missing("上传文件不存在");
        return path;
    }

    private Object filePreview(JsonNode data, String kind) {
        Path path = file(data, kind);
        if (kind.equals("PARQUET")) return parquetMetadata(path);
        var settings = new com.univocity.parsers.csv.CsvParserSettings();
        settings.setHeaderExtractionEnabled(true);
        settings.setReadInputOnSeparateThread(false);
        settings.setMaxColumns(200);
        settings.setMaxCharsPerColumn(65536);
        var parser = new com.univocity.parsers.csv.CsvParser(settings);
        try (BufferedReader input = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            parser.beginParsing(input);
            String[] record = parser.parseNext();
            String[] headers = parser.getContext().headers();
            if (headers == null || headers.length == 0) throw Api.bad("CSV 文件缺少可用列名");
            var columns = java.util.Arrays.stream(headers).limit(150)
                .map(name -> new Column(name == null ? "" : name.replaceFirst("^\uFEFF", ""),"STRING",true,"" )).toList();
            List<List<String>> rows = new ArrayList<>();
            while (record != null && rows.size() < 20) {
                List<String> row = new ArrayList<>();
                for (int i = 0; i < columns.size(); i++) {
                    String value = i < record.length && record[i] != null ? record[i] : "";
                    row.add(value.substring(0,Math.min(value.length(),200)));
                }
                rows.add(row);
                if (rows.size() < 20) record = parser.parseNext();
            }
            return Map.of("tables", List.of(), "columns",columns,"rows",rows,"message","CSV 使用首行为列名，实际类型由采集映射指定");
        } catch (IOException | java.io.UncheckedIOException | com.univocity.parsers.common.TextParsingException error) {
            throw Api.bad("CSV 预览失败，请检查 UTF-8 编码");
        } finally {
            parser.stopParsing();
        }
    }

    private Object parquetMetadata(Path path) {
        try (RandomAccessFile reader = new RandomAccessFile(path.toFile(),"r")) {
            long length = reader.length();
            if (length < 12) throw Api.bad("Parquet 文件长度无效");
            reader.seek(length - 8);
            int footerLength = Integer.reverseBytes(reader.readInt());
            if (reader.readInt() != 0x50415231 || footerLength <= 0 || footerLength > 4194304 || footerLength > length - 12) {
                throw Api.bad("Parquet 文件元数据无效或过大");
            }
            byte[] footer = new byte[footerLength];
            reader.seek(length - 8 - footerLength);
            reader.readFully(footer);
            var metadata = org.apache.parquet.format.Util.readFileMetaData(new ByteArrayInputStream(footer));
            var columns = metadata.getSchema().stream().skip(1).limit(150)
                .map(field -> new Column(field.getName(),field.isSetType() ? field.getType().toString() : "GROUP",
                    field.getRepetition_type() != org.apache.parquet.format.FieldRepetitionType.REQUIRED,"" )).toList();
            return Map.of("tables",List.of(),"columns",columns,"rowCount",metadata.getNum_rows(),"message","Parquet 文件字段和总行数");
        } catch (IOException | IllegalArgumentException error) {
            throw Api.bad("无法读取 Parquet 元数据");
        }
    }
}
