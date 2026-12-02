package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.math.BigDecimal;
import java.sql.Time;
import java.time.LocalTime;
import java.util.Collections;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

class ComplexTypePlanMergeTest {
  @Test
  void malformedDecimalFormattingKeepsMainFallback() {
    assertEquals(
        "[1]",
        new ComplexDataTypeParser()
            .formatComplexTypeString("[1]", "ARRAY", "ARRAY<DECIMAL(10,2147483648)>"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void timeAndDecimalShareNestedPlans(boolean mixedCase) throws Exception {
    String schema =
        mixedCase
            ? "MaP<STRING,StRuCt<amount:DeCiMaL(20,6),clock:TiMe(6),empty:StRuCt<>,clocks:aRrAy<TiMe(6)>>>"
            : "MAP<STRING,STRUCT<amount:DECIMAL(20,6),clock:TIME(6),empty:STRUCT<>,clocks:ARRAY<TIME(6)>>>";
    String json =
        "{\"x\":{\"amount\":123456789012.123456,\"clock\":\"09:15:00.120000\",\"empty\":{},\"clocks\":[\"23:59:59.999999\",null]}}";
    String expected =
        "{\"x\":{\"amount\":123456789012.123456,\"clock\":\"09:15:00.12\",\"empty\":{},\"clocks\":[\"23:59:59.999999\",null]}}";
    ComplexTypePlan.CACHE.invalidateAll();
    try (MockedStatic<MetadataParser> metadata =
        mockStatic(MetadataParser.class, CALLS_REAL_METHODS)) {
      ComplexDataTypeParser parser = new ComplexDataTypeParser();
      for (int row = 0; row < 3; row++) {
        DatabricksMap<?, ?> map = parser.parseJsonStringToDbMap(json, schema);
        DatabricksStruct struct = assertInstanceOf(DatabricksStruct.class, map.get("x"));
        Object[] attributes = struct.getAttributes();
        assertEquals(new BigDecimal("123456789012.123456"), attributes[0]);
        assertInstanceOf(Time.class, attributes[1]);
        assertEquals(
            0, assertInstanceOf(DatabricksStruct.class, attributes[2]).getAttributes().length);
        assertInstanceOf(DatabricksArray.class, attributes[3]);
        assertEquals(
            LocalTime.parse("09:15:00.12"),
            struct.getAttributes(Collections.singletonMap("TIME", LocalTime.class))[1]);
        assertEquals(expected, map.toString());
        assertEquals(expected, parser.formatComplexTypeStringForResult(json, "MAP", schema));
      }
      metadata.verify(() -> MetadataParser.parseMapMetadataParts(schema), times(1));
      ComplexTypePlan plan = ComplexTypePlan.of(schema);
      assertTrue(plan.containsTime);
      assertTrue(plan.containsDecimal);
      assertTrue(plan.value.fields.get("clock").time);
    } finally {
      ComplexTypePlan.CACHE.invalidateAll();
    }
  }

  @Test
  void arrowUnitsRemainColumnLocalWithSharedLogicalPlan() throws Exception {
    String schema = "ARRAY<TIME(6)>";
    ComplexTypePlan logical = ComplexTypePlan.of(schema);
    ComplexDataTypeParser seconds =
        new ComplexDataTypeParser(true, null, arrayField(TimeUnit.SECOND, 32));
    ComplexDataTypeParser micros =
        new ComplexDataTypeParser(true, null, arrayField(TimeUnit.MICROSECOND, 64));
    for (int row = 0; row < 3; row++) {
      assertEquals(
          "[\"09:15:00\"]", seconds.parseJsonStringToDbArray("[33300]", schema).toString());
      assertEquals(
          "[\"09:15:00.123456\"]",
          micros.parseJsonStringToDbArray("[33300123456]", schema).toString());
      assertSame(logical, ComplexTypePlan.of(schema));
    }
  }

  private static Field arrayField(TimeUnit unit, int bits) {
    Field element = new Field("element", FieldType.nullable(new ArrowType.Time(unit, bits)), null);
    return new Field(
        "clocks", FieldType.nullable(ArrowType.List.INSTANCE), Collections.singletonList(element));
  }
}
