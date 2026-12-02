package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.common.util.DatabricksThriftUtil;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.exception.DatabricksDriverException;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.model.client.thrift.generated.*;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.jdbc.telemetry.TelemetryHelper;
import java.sql.Types;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

class TimeResultConversionTest {
  @ParameterizedTest
  @ValueSource(strings = {"INT", "ARRAY<TIME(6)>", "STRUCT<clock:TIME(6)>", "MAP<STRING,TIME(6)>"})
  void nonTimeMapValuesDoNotAllocateTimeSidecars(String valueType) throws Exception {
    DatabricksMap<String, Object> values =
        new DatabricksMap<>(Collections.singletonMap("a", null), "MAP<STRING," + valueType + ">");
    Map<?, ?> sidecar = timeSidecar(values);
    assertSame(Collections.emptyMap(), sidecar);
    assertNull(sidecar.get(new Object()));
    assertFalse(sidecar.containsKey(new Object()));
    assertNull(sidecar.remove(new Object()));
    values.put("b", null);
    values.remove("a");
    assertEquals("{\"b\":null}", values.toString());
    assertTrue(sidecar.isEmpty());
  }

  @Test
  void timeMapValuesKeepIdentitySidecars() throws Exception {
    DatabricksMap<String, Object> values =
        new DatabricksMap<>(
            Collections.singletonMap("a", "09:15:00.123456"), "MAP<STRING,TIME(6)>");
    Map<?, ?> sidecar = timeSidecar(values);
    assertInstanceOf(IdentityHashMap.class, sidecar);
    assertEquals(LocalTime.parse("09:15:00.123456"), sidecar.get(values.get("a")));
    assertEquals("{\"a\":\"09:15:00.123456\"}", values.toString());
  }

  private static Map<?, ?> timeSidecar(DatabricksMap<?, ?> values) throws Exception {
    java.lang.reflect.Field sidecar = DatabricksMap.class.getDeclaredField("timeValues");
    sidecar.setAccessible(true);
    return (Map<?, ?>) sidecar.get(values);
  }

  @Test
  void explicitNullTimeKeysKeepTheirPlaceholder() throws Exception {
    DatabricksMap<?, ?> values =
        new ComplexDataTypeParser()
            .parseJsonStringToDbMap("[{\"key\":null,\"value\":1}]", "MAP<TIME(6),INT>");
    assertEquals(1, values.get("null"));
    assertEquals("{\"null\":1}", values.toString());
    assertSame(Collections.emptyMap(), timeSidecar(values));
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "[1]|MAP<STRING,TIME(6)>|JSON_PARSING_ERROR|1032",
        "[\"not-a-clock\"]|ARRAY<TIME(6)>|RESULT_SET_ERROR|1004"
      })
  void publicFormatterPreservesErrorTaxonomy(
      String json, String metadata, DatabricksDriverErrorCode code, int numericCode) {
    List<String> emittedNames = new ArrayList<>();
    try (MockedStatic<TelemetryHelper> telemetry = mockStatic(TelemetryHelper.class)) {
      telemetry
          .when(() -> TelemetryHelper.exportFailureLog(any(), anyString(), anyString(), any()))
          .thenAnswer(
              invocation -> {
                emittedNames.add(invocation.getArgument(1, String.class));
                return null;
              });
      DatabricksDriverException exception =
          assertThrows(
              DatabricksDriverException.class,
              () ->
                  new ComplexDataTypeParser()
                      .formatComplexTypeString(
                          json, metadata.substring(0, metadata.indexOf('<')), metadata));
      DatabricksParsingException cause =
          assertInstanceOf(DatabricksParsingException.class, exception.getCause());
      assertEquals(code.name(), cause.getSQLState());
      assertEquals(numericCode, cause.getErrorCode());
      assertFalse(emittedNames.isEmpty());
      String emittedName = emittedNames.get(emittedNames.size() - 1);
      assertEquals(code.name(), emittedName);
      assertEquals(numericCode, DatabricksDriverErrorCode.valueOf(emittedName).getCode());
      assertEquals(cause.getMessage(), exception.getMessage());
      assertFalse(exception.getMessage().contains(json));
    }
  }

  @ParameterizedTest
  @CsvSource({"NANOSECOND,3", "MICROSECOND,6"})
  void serializedArrowTimeSchemasReachThriftColumnMetadata(TimeUnit unit, int scale)
      throws Exception {
    Map<String, String> fieldMetadata =
        unit == TimeUnit.NANOSECOND
            ? Collections.singletonMap("SPARK::time::precision", Integer.toString(scale))
            : Collections.emptyMap();
    Field field =
        new Field(
            "clock", new FieldType(true, new ArrowType.Time(unit, 64), null, fieldMetadata), null);
    Schema schema = new Schema(Collections.singletonList(field));
    TTypeDesc type =
        new TTypeDesc()
            .setTypes(
                Collections.singletonList(
                    TTypeEntry.primitiveEntry(new TPrimitiveTypeEntry(TTypeId.STRING_TYPE))));
    TGetResultSetMetadataResp manifest =
        new TGetResultSetMetadataResp()
            .setArrowSchema(schema.serializeAsMessage())
            .setSchema(
                new TTableSchema()
                    .setColumns(
                        Collections.singletonList(
                            new TColumnDesc()
                                .setColumnName("clock")
                                .setTypeDesc(type)
                                .setPosition(0))));
    List<String> arrowMetadata = DatabricksThriftUtil.getArrowMetadata(manifest);
    assertEquals(Collections.singletonList("TIME(" + scale + ")"), arrowMetadata);
    DatabricksResultSetMetaData metadata =
        new DatabricksResultSetMetaData(
            new StatementId("serialized-time"),
            manifest,
            0,
            1,
            arrowMetadata,
            mock(IDatabricksConnectionContext.class));
    assertEquals(Types.TIME, metadata.getColumnType(1));
    assertEquals("TIME", metadata.getColumnTypeName(1));
    assertEquals(scale, metadata.getScale(1));
  }

  @Test
  void seaInlineStringCanonicalizesTimeFractions() throws Exception {
    try (DatabricksResultSet result =
        TimeRoundTwoRegressionTest.inlineResult(
            "ARRAY<TIME(6)>", "[\"09:15:00.120000\"]", false, false)) {
      assertTrue(result.next());
      assertEquals("[\"09:15:00.12\"]", result.getString(1));
      assertEquals("[\"09:15:00.12\"]", result.getString("clock"));
    }
  }

  @Test
  void seaInlineStringRejectsMalformedTimeLeaves() throws Exception {
    try (DatabricksResultSet result =
        TimeRoundTwoRegressionTest.inlineResult(
            "ARRAY<TIME(6)>", "[\"not-a-clock\"]", false, false)) {
      assertTrue(result.next());
      DatabricksParsingException exception =
          assertThrows(DatabricksParsingException.class, () -> result.getString(1));
      assertEquals("Invalid TIME value", exception.getMessage());
      assertEquals("RESULT_SET_ERROR", exception.getSQLState());
      assertEquals(1004, exception.getErrorCode());
    }
  }
}
