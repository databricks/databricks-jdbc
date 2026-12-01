package com.databricks.jdbc.api.impl;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.common.util.DatabricksTypeUtil;
import java.sql.Time;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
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

  @Test
  void cachedMapMetadataDoesNotMixConcurrentSchemas() throws Exception {
    ComplexDataTypeParser parser = new ComplexDataTypeParser();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> integers =
          executor.submit(
              () -> {
                for (int row = 0; row < 100; row++) {
                  Map<?, ?> value = parser.parseJsonStringToDbMap("{\"a\":1}", "MAP<STRING,INT>");
                  assertEquals(1, value.get("a"));
                }
                return null;
              });
      Future<?> times =
          executor.submit(
              () -> {
                for (int row = 0; row < 100; row++) {
                  Map<?, ?> value =
                      parser.parseJsonStringToDbMap(
                          "{\"a\":\"09:15:00.123456\"}", "MAP<STRING,TIME(6)>");
                  assertInstanceOf(Time.class, value.get("a"));
                  assertEquals("{\"a\":\"09:15:00.123456\"}", value.toString());
                }
                return null;
              });
      integers.get(10, TimeUnit.SECONDS);
      times.get(10, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
  }
}
