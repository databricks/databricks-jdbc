package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.common.util.DatabricksTypeUtil;
import java.sql.Time;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedStatic;

class TimeMapPlanTest {
  @Test
  void mapMetadataIsParsedOnceForAColumn() throws Exception {
    try (MockedStatic<MetadataParser> metadata =
        mockStatic(MetadataParser.class, CALLS_REAL_METHODS)) {
      ComplexDataTypeParser parser = new ComplexDataTypeParser();
      for (int row = 0; row < 10; row++) {
        assertEquals(
            1, parser.parseJsonStringToDbMap("{\"a\":1}", new String("MAP<STRING,INT>")).get("a"));
      }
      metadata.verify(() -> MetadataParser.parseMapMetadataParts("MAP<STRING,INT>"), atMost(1));
    }
  }

  @Test
  void nonTimeMapCellsSkipTimeClassificationAfterTheFirstRow() throws Exception {
    try (MockedStatic<DatabricksTypeUtil> types =
        mockStatic(DatabricksTypeUtil.class, CALLS_REAL_METHODS)) {
      ComplexDataTypeParser parser = new ComplexDataTypeParser();
      parser.parseJsonStringToDbMap("{\"a\":1}", "MAP<STRING,INT>");
      types.clearInvocations();
      for (int row = 0; row < 10; row++) {
        DatabricksMap<?, ?> value = parser.parseJsonStringToDbMap("{\"a\":1}", "MAP<STRING,INT>");
        assertEquals("{\"a\":1}", value.toString());
      }
      types.verify(() -> DatabricksTypeUtil.isTimeType(any()), never());
    }
  }

  private interface Cell {
    void read(ComplexDataTypeParser parser) throws Exception;
  }

  static Stream<Arguments> concurrentSchemas() {
    Cell integers =
        parser -> {
          Map<?, ?> value = parser.parseJsonStringToDbMap("{\"a\":1}", "MAP<STRING,INT>");
          assertEquals(1, value.get("a"));
        };
    Cell times =
        parser -> {
          Map<?, ?> value =
              parser.parseJsonStringToDbMap("{\"a\":\"09:15:00.123456\"}", "MAP<STRING,TIME(6)>");
          assertInstanceOf(Time.class, value.get("a"));
          assertEquals("{\"a\":\"09:15:00.123456\"}", value.toString());
        };
    Cell array =
        parser ->
            assertEquals(
                "[\"01:02:03.123456\"]",
                parser.formatComplexTypeString("[\"01:02:03.123456\"]", "ARRAY", "ARRAY<TIME(6)>"));
    Cell map =
        parser ->
            assertEquals(
                "{\"a\":\"01:02:03.123456\"}",
                parser.formatComplexTypeString(
                    "{\"a\":\"01:02:03.123456\"}", "MAP", "MAP<STRING,TIME(6)>"));
    return Stream.of(
        Arguments.of("parse", 100, integers, times), Arguments.of("format", 1000, array, map));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("concurrentSchemas")
  void cachedMetadataDoesNotMixConcurrentSchemas(
      String entryPoint, int rows, Cell first, Cell second) throws Exception {
    ComplexDataTypeParser parser = new ComplexDataTypeParser();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      List<Future<?>> readers = new ArrayList<>();
      for (Cell cell : Arrays.asList(first, second)) {
        readers.add(
            executor.submit(
                () -> {
                  for (int row = 0; row < rows; row++) {
                    cell.read(parser);
                  }
                  return null;
                }));
      }
      for (Future<?> reader : readers) {
        reader.get(10, TimeUnit.SECONDS);
      }
    } finally {
      executor.shutdownNow();
    }
  }
}
