package com.warehouse;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.format.Type;
import org.apache.parquet.format.Util;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SourcePreviewTest {
    @TempDir Path work;

    private final Json json = new Json(new ObjectMapper());
    private final Registry registry = mock(Registry.class);

    @Test void previewParsesQuotedCsvWithPhysicalLineBreaks() throws Exception {
        var values = json.mapper.valueToTree(inspect("CSV","csv",
            "\uFEFFregion,display_name\r\n华北,\"甲,乙\"\r\n华南,\"换\n行\"\r\n".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        assertEquals("region",values.path("columns").get(0).path("name").asText());
        assertEquals("甲,乙",values.path("rows").get(0).get(1).asText());
        assertEquals("换\n行",values.path("rows").get(1).get(1).asText());
    }

    @Test void previewReadsParquetMetadataAndRejectsInvalidFooter() throws Exception {
        var schema = List.of(new SchemaElement("root").setNum_children(1),
            new SchemaElement("reading").setType(Type.INT64).setRepetition_type(FieldRepetitionType.OPTIONAL));
        var footer = new ByteArrayOutputStream();
        Util.writeFileMetaData(new FileMetaData(1,schema,17,List.of()),footer);
        var file = ByteBuffer.allocate(footer.size()+12).order(ByteOrder.LITTLE_ENDIAN);
        file.put(new byte[]{'P','A','R','1'}).put(footer.toByteArray()).putInt(footer.size()).put(new byte[]{'P','A','R','1'});
        var preview = json.mapper.valueToTree(inspect("PARQUET","parquet",file.array()));
        assertEquals(17,preview.path("rowCount").asInt());
        assertEquals("reading",preview.path("columns").get(0).path("name").asText());
        assertEquals("INT64",preview.path("columns").get(0).path("type").asText());
        assertThrows(Api.class,() -> inspect("PARQUET","parquet",new byte[12]));
    }

    private Object inspect(String kind,String extension,byte[] content) throws Exception {
        String file = UUID.randomUUID() + "." + extension;
        Files.createDirectories(work.resolve("uploads"));
        Files.write(work.resolve("uploads").resolve(file),content);
        var config = new ConfigurationValues(java.util.Base64.getEncoder().encodeToString(new byte[32]),
            "bootstrap-000000000000000000000000","service-000000000000000000000000000",
            java.net.URI.create("http://localhost"),work.toString(),"","");
        var data = json.map().put("kind",kind).put("fileId",file).toString();
        when(registry.need("SOURCE",1)).thenReturn(new Records.Entry(1,"SOURCE","File",data,null,1,null));
        return new Sources(registry,json,config).tables(1,null);
    }
}
