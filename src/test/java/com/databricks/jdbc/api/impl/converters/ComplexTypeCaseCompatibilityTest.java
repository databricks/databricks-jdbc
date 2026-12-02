package com.databricks.jdbc.api.impl.converters;

import static org.junit.jupiter.api.Assertions.*;

import com.databricks.jdbc.api.impl.ComplexDataTypeParser;
import com.databricks.jdbc.api.impl.DatabricksArray;
import com.databricks.jdbc.api.impl.DatabricksMap;
import com.databricks.jdbc.api.impl.DatabricksStruct;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import java.util.Collections;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ComplexTypeCaseCompatibilityTest {
  @ParameterizedTest
  @ValueSource(strings = {"ARRAY<int>", "array<int>", "ArRaY<int>"})
  void arrayConstructorAndParserPreserveCaseInsensitiveMetadata(String metadata) throws Exception {
    assertArrayEquals(
        new Object[] {1},
        (Object[]) new DatabricksArray(Collections.singletonList("1"), metadata).getArray());
    assertArrayEquals(
        new Object[] {1},
        (Object[])
            new ComplexDataTypeParser().parseJsonStringToDbArray("[1]", metadata).getArray());
  }

  @ParameterizedTest
  @ValueSource(strings = {"ARRAY<int>", "array<int>", "ArRaY<int>"})
  void realArrowArrayPreservesCaseInsensitiveMetadata(String metadata) throws Exception {
    try (RootAllocator allocator = new RootAllocator();
        ListVector vector = ListVector.empty("arr", allocator)) {
      IntVector values =
          (IntVector)
              vector.addOrGetVector(FieldType.nullable(new ArrowType.Int(32, true))).getVector();
      vector.allocateNew();
      vector.startNewValue(0);
      values.setSafe(0, 1);
      vector.endValue(0, 1);
      vector.setValueCount(1);

      DatabricksArray array =
          (DatabricksArray)
              ArrowToJavaObjectConverter.convert(
                  vector, 0, ColumnInfoTypeName.ARRAY, metadata, new ColumnInfo());

      assertArrayEquals(new Object[] {1}, (Object[]) array.getArray());
      assertEquals("[1]", array.toString());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"MAP<STRING,int>", "map<STRING,int>", "MaP<STRING,int>"})
  void mapConstructorPreservesCaseInsensitiveMetadata(String metadata) {
    DatabricksMap<String, Object> map =
        new DatabricksMap<>(Collections.singletonMap("key", "1"), metadata);

    assertEquals(1, map.get("key"));
    assertEquals("{\"key\":1}", map.toString());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "STRUCT<CaseSensitive:int>",
        "struct<CaseSensitive:int>",
        "StRuCt<CaseSensitive:int>"
      })
  void structConstructorAndParserPreserveCaseInsensitiveMetadata(String metadata) throws Exception {
    DatabricksStruct struct =
        new DatabricksStruct(Collections.singletonMap("CaseSensitive", "1"), metadata);

    assertArrayEquals(new Object[] {1}, struct.getAttributes());
    assertEquals(metadata, struct.getSQLTypeName());
    assertEquals("{\"CaseSensitive\":1}", struct.toString());
    assertArrayEquals(
        new Object[] {1},
        new ComplexDataTypeParser()
            .parseJsonStringToDbStruct("{\"CaseSensitive\":1}", metadata)
            .getAttributes());
  }
}
