package com.databricks.jdbc.api.impl;

import static com.databricks.jdbc.common.DatabricksJdbcConstants.ARROW_METADATA_KEY;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.common.StatementType;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.dbclient.impl.http.DatabricksHttpClientFactory;
import com.databricks.jdbc.model.core.*;
import com.databricks.sdk.service.sql.StatementState;
import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Collections;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.complex.*;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.*;
import org.apache.arrow.vector.util.SchemaUtility;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

class TimeArrowBatchTest {
  @ParameterizedTest
  @CsvSource({"stream,6", "stream,9", "batch,6", "batch,9", "public,6", "public,9"})
  void scalarTimeMatchesArrowStream(String encoding, int scale) throws Exception {
    String text = scale == 6 ? "09:15:00.123456" : "09:15:00.123456789";
    LocalTime time = LocalTime.parse(text);
    Field field =
        new Field(
            "clock",
            new FieldType(
                true,
                new ArrowType.Time(TimeUnit.NANOSECOND, 64),
                null,
                Collections.singletonMap("SPARK::time::precision", Integer.toString(scale))),
            null);
    for (ColumnInfoTypeName typeName :
        Arrays.asList(ColumnInfoTypeName.TIME, ColumnInfoTypeName.STRING, null)) {
      try (RootAllocator allocator = new RootAllocator();
          TimeNanoVector vector = (TimeNanoVector) field.createVector(allocator)) {
        vector.allocateNew(2);
        vector.setSafe(0, time.toNanoOfDay());
        vector.setNull(1);
        vector.setValueCount(2);
        ColumnInfo column = column("TIME(" + scale + ")", typeName);
        assertScalar(vector, column, encoding, time, text, scale);
      }
    }
  }

  private static void assertScalar(
      FieldVector vector,
      ColumnInfo column,
      String encoding,
      LocalTime time,
      String text,
      int scale)
      throws Exception {
    withResult(
        vector,
        column,
        encoding,
        true,
        result -> {
          assertEquals(Types.TIME, result.getMetaData().getColumnType(1));
          assertEquals("TIME", result.getMetaData().getColumnTypeName(1));
          assertEquals(Time.class.getName(), result.getMetaData().getColumnClassName(1));
          assertEquals(scale, result.getMetaData().getScale(1));
          assertTrue(result.next());
          assertEquals(text, result.getString(1));
          assertEquals(text, result.getObject(1, String.class));
          assertEquals(time, result.getObject(1, LocalTime.class));
          assertEquals(time.getNano(), result.getTimestamp(1).getNanos());
          assertEquals(
              Timestamp.valueOf(time.atDate(java.time.LocalDate.of(1970, 1, 1))),
              result.getObject(1, Timestamp.class));
          assertEquals(text, read(result.getCharacterStream(1)));
          assertEquals(
              text, new String(result.getAsciiStream(1).readAllBytes(), StandardCharsets.US_ASCII));
          assertInstanceOf(Time.class, result.getObject(1));
          assertEquals(
              time.getNano() / 1_000_000, Math.floorMod(result.getTime(1).getTime(), 1000));
          assertTrue(result.next());
          assertNull(result.getObject(1, LocalTime.class));
          assertTrue(result.wasNull());
          assertNull(result.getString(1));
          assertNull(result.getTimestamp(1));
          assertFalse(result.next());
        });
  }

  @ParameterizedTest
  @ValueSource(strings = {"stream", "batch", "public"})
  void nestedTimeMatchesArrowStream(String encoding) throws Exception {
    for (String shape : Arrays.asList("ARRAY", "MAP", "STRUCT")) {
      for (boolean complex : Arrays.asList(false, true)) {
        String type =
            shape.equals("ARRAY")
                ? "ARRAY<TIME(9)>"
                : shape.equals("MAP") ? "MAP<STRING,TIME(9)>" : "STRUCT<clock:TIME(9)>";
        String expected =
            shape.equals("ARRAY")
                ? "[\"09:15:00.123456789\"]"
                : "{\"clock\":\"09:15:00.123456789\"}";
        try (RootAllocator allocator = new RootAllocator();
            FieldVector vector =
                encoding.equals("public")
                    ? textVector(allocator, expected)
                    : nativeVector(allocator, shape, type)) {
          withResult(
              vector,
              column(type, ColumnInfoTypeName.valueOf(shape)),
              encoding,
              complex,
              result -> {
                assertTrue(result.next());
                assertEquals(expected, result.getString(1));
                if (complex) {
                  Object value = result.getObject(1);
                  if (value instanceof DatabricksArray) {
                    try (java.sql.ResultSet elements = ((DatabricksArray) value).getResultSet()) {
                      assertTrue(elements.next());
                      assertEquals("09:15:00.123456789", elements.getObject(2, String.class));
                    }
                  } else {
                    assertEquals(expected, value.toString());
                  }
                }
                assertTrue(result.next());
                assertNull(result.getString(1));
                assertTrue(result.wasNull());
                assertFalse(result.next());
              });
        }
      }
    }
  }

  private static FieldVector textVector(RootAllocator allocator, String value) {
    VarCharVector vector = new VarCharVector("clock", allocator);
    vector.allocateNew();
    vector.setSafe(0, value.getBytes(StandardCharsets.UTF_8));
    vector.setNull(1);
    vector.setValueCount(2);
    return vector;
  }

  private static FieldVector nativeVector(RootAllocator allocator, String shape, String type) {
    Field time =
        new Field(
            shape.equals("ARRAY") ? "element" : shape.equals("MAP") ? "value" : "clock",
            FieldType.nullable(new ArrowType.Time(TimeUnit.NANOSECOND, 64)),
            null);
    Field field;
    if (shape.equals("MAP")) {
      Field key = new Field("key", FieldType.notNullable(ArrowType.Utf8.INSTANCE), null);
      field =
          new Field(
              "clock",
              new FieldType(
                  true,
                  new ArrowType.Map(false),
                  null,
                  Collections.singletonMap(ARROW_METADATA_KEY, type)),
              Collections.singletonList(
                  new Field(
                      "entries",
                      FieldType.notNullable(ArrowType.Struct.INSTANCE),
                      Arrays.asList(key, time))));
    } else {
      field =
          new Field(
              "clock",
              new FieldType(
                  true,
                  shape.equals("ARRAY") ? ArrowType.List.INSTANCE : ArrowType.Struct.INSTANCE,
                  null,
                  Collections.singletonMap(ARROW_METADATA_KEY, type)),
              Collections.singletonList(time));
    }
    FieldVector vector = field.createVector(allocator);
    vector.allocateNew();
    long nanos = LocalTime.parse("09:15:00.123456789").toNanoOfDay();
    if (vector instanceof MapVector) {
      MapVector map = (MapVector) vector;
      StructVector entries = (StructVector) map.getDataVector();
      map.startNewValue(0);
      ((VarCharVector) entries.getChild("key"))
          .setSafe(0, "clock".getBytes(StandardCharsets.UTF_8));
      ((TimeNanoVector) entries.getChild("value")).setSafe(0, nanos);
      entries.setIndexDefined(0);
      map.endValue(0, 1);
      map.setNull(1);
    } else if (vector instanceof ListVector) {
      ListVector list = (ListVector) vector;
      list.startNewValue(0);
      ((TimeNanoVector) list.getDataVector()).setSafe(0, nanos);
      list.endValue(0, 1);
      list.setNull(1);
    } else {
      StructVector struct = (StructVector) vector;
      ((TimeNanoVector) struct.getChild("clock")).setSafe(0, nanos);
      struct.setIndexDefined(0);
      struct.setNull(1);
    }
    vector.setValueCount(2);
    return vector;
  }

  private static ColumnInfo column(String typeText, ColumnInfoTypeName type) {
    return new ColumnInfo()
        .setName("clock")
        .setPosition(0L)
        .setTypeName(type)
        .setTypeText(typeText);
  }

  private interface Check {
    void run(DatabricksResultSet result) throws Exception;
  }

  private static void withResult(
      FieldVector vector, ColumnInfo column, String encoding, boolean complex, Check check)
      throws Exception {
    IDatabricksSession session = mock(IDatabricksSession.class);
    IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
    when(session.getConnectionContext()).thenReturn(context);
    when(context.isBoundedSeaApiEnabled()).thenReturn(true);
    when(context.isComplexDatatypeSupportEnabled()).thenReturn(complex);
    when(context.getChunkReadyTimeoutSeconds()).thenReturn(5);
    ResultManifest manifest =
        new ResultManifest()
            .setFormat(encoding.equals("stream") ? Format.ARROW_STREAM : Format.ARROW_BATCH)
            .setTotalRowCount(2L)
            .setTotalChunkCount(1L)
            .setSchema(
                new ResultSchema()
                    .setColumnCount(1L)
                    .setColumns(Collections.singletonList(column)));
    ResultData data = new ResultData().setRowCount(2L).setChunkIndex(0L);
    try (VectorSchemaRoot root = VectorSchemaRoot.of(vector);
        ByteArrayOutputStream output = new ByteArrayOutputStream()) {
      root.setRowCount(2);
      if (encoding.equals("stream")) {
        try (ArrowStreamWriter writer = new ArrowStreamWriter(root, null, output)) {
          writer.start();
          writer.writeBatch();
          writer.end();
        }
        data.setAttachment(output.toByteArray());
      } else {
        try (ArrowRecordBatch batch = new VectorUnloader(root).getRecordBatch()) {
          MessageSerializer.serialize(new WriteChannel(Channels.newChannel(output)), batch);
        }
        data.setArrowBatches(
            Collections.singletonList(
                new ArrowBatch().setBatch(output.toByteArray()).setRowCount(2L)));
        if (!encoding.equals("public"))
          manifest.setArrowSchema(SchemaUtility.serialize(root.getSchema()));
      }
    }
    try (MockedStatic<DatabricksHttpClientFactory> factory =
        mockStatic(DatabricksHttpClientFactory.class)) {
      factory
          .when(DatabricksHttpClientFactory::getInstance)
          .thenReturn(mock(DatabricksHttpClientFactory.class));
      IExecutionResult execution =
          ExecutionResultFactory.getResultSet(
              data, manifest, new StatementId("apc-time"), session, null);
      try {
        assertTrue(execution.next());
        if (column.getTypeText().startsWith("TIME(")) {
          assertEquals(
              LocalTime.parse(
                  column.getTypeText().equals("TIME(6)")
                      ? "09:15:00.123456"
                      : "09:15:00.123456789"),
              execution.getTemporalObject(0));
        }
      } finally {
        execution.close();
      }
      try (DatabricksResultSet result =
          new DatabricksResultSet(
              new StatementStatus().setState(StatementState.SUCCEEDED),
              new StatementId("apc-time"),
              data,
              manifest,
              StatementType.QUERY,
              session,
              null)) {
        check.run(result);
      }
    }
  }

  private static String read(java.io.Reader reader) throws Exception {
    StringBuilder text = new StringBuilder();
    int c;
    while ((c = reader.read()) != -1) text.append((char) c);
    return text.toString();
  }
}
