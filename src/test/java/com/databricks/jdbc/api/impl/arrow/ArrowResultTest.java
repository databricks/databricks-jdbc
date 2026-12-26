package com.databricks.jdbc.api.impl.arrow;

import static com.databricks.jdbc.TestConstants.*;
import static java.lang.Math.min;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.databricks.jdbc.api.impl.ComplexDataTypeParser;
import com.databricks.jdbc.api.impl.DatabricksConnectionContextFactory;
import com.databricks.jdbc.api.impl.DatabricksGeography;
import com.databricks.jdbc.api.impl.DatabricksGeometry;
import com.databricks.jdbc.api.impl.DatabricksSession;
import com.databricks.jdbc.api.impl.DatabricksStruct;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.api.internal.IDatabricksSession;
import com.databricks.jdbc.api.internal.IDatabricksStatementInternal;
import com.databricks.jdbc.common.CompressionCodec;
import com.databricks.jdbc.dbclient.IDatabricksHttpClient;
import com.databricks.jdbc.dbclient.impl.common.StatementId;
import com.databricks.jdbc.dbclient.impl.sqlexec.DatabricksSdkClient;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.client.thrift.generated.TColumnDesc;
import com.databricks.jdbc.model.client.thrift.generated.TFetchResultsResp;
import com.databricks.jdbc.model.client.thrift.generated.TGetResultSetMetadataResp;
import com.databricks.jdbc.model.client.thrift.generated.TPrimitiveTypeEntry;
import com.databricks.jdbc.model.client.thrift.generated.TRowSet;
import com.databricks.jdbc.model.client.thrift.generated.TSparkArrowResultLink;
import com.databricks.jdbc.model.client.thrift.generated.TTableSchema;
import com.databricks.jdbc.model.client.thrift.generated.TTypeDesc;
import com.databricks.jdbc.model.client.thrift.generated.TTypeEntry;
import com.databricks.jdbc.model.client.thrift.generated.TTypeId;
import com.databricks.jdbc.model.core.ChunkLinkFetchResult;
import com.databricks.jdbc.model.core.ColumnInfo;
import com.databricks.jdbc.model.core.ColumnInfoTypeName;
import com.databricks.jdbc.model.core.ExternalLink;
import com.databricks.jdbc.model.core.Format;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.core.ResultManifest;
import com.databricks.jdbc.model.core.ResultSchema;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import com.databricks.sdk.service.sql.BaseChunkInfo;
import com.google.common.collect.ImmutableList;
import java.io.*;
import java.nio.file.Files;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.ArrowWriter;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.http.HttpEntity;
import org.apache.http.StatusLine;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpUriRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class ArrowResultTest {
  private final List<BaseChunkInfo> chunkInfos = new ArrayList<>();
  @Mock TGetResultSetMetadataResp metadataResp;
  @Mock TRowSet resultData;
  @Mock TFetchResultsResp fetchResultsResp;
  @Mock IDatabricksSession session;
  @Mock IDatabricksStatementInternal parentStatement;
  private final int numberOfChunks = 10;
  private final Random random = new Random();
  private final long rowsInChunk = 110L;
  private static final String JDBC_URL =
      "jdbc:databricks://sample-host.18.azuredatabricks.net:4423/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/99999999;";
  private static final String CHUNK_URL_PREFIX = "chunk.databricks.com/";
  private static final StatementId STATEMENT_ID = new StatementId("statement_id");
  @Mock DatabricksSdkClient mockedSdkClient;
  @Mock IDatabricksHttpClient mockHttpClient;
  @Mock CloseableHttpResponse httpResponse;
  @Mock HttpEntity httpEntity;
  @Mock StatusLine mockedStatusLine;

  @BeforeEach
  public void setup() throws Exception {
    setupChunks();
  }

  @Test
  public void testInitEmptyArrowResult() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, new Properties());
    when(session.getConnectionContext()).thenReturn(connectionContext);
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(0L)
            .setTotalRowCount(0L)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));
    ResultData resultData = new ResultData().setExternalLinks(new ArrayList<>());
    ArrowResult result = new ArrowResult(resultManifest, resultData, STATEMENT_ID, session);
    assertDoesNotThrow(result::close);
    assertFalse(result.hasNext());
  }

  @Test
  public void testEmptyChunkProvider() {
    EmptyChunkProvider provider = new EmptyChunkProvider();
    assertFalse(provider.hasNextChunk());
    assertFalse(provider.next());
    assertNull(provider.getChunk());
    assertEquals(0, provider.getRowCount());
    assertEquals(0, provider.getChunkCount());
    assertFalse(provider.isClosed());
    provider.close();
    assertTrue(provider.isClosed());
  }

  @Test
  public void testEmptyResultPreservesSchema() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, new Properties());
    when(session.getConnectionContext()).thenReturn(connectionContext);
    List<ColumnInfo> columns =
        List.of(
            new ColumnInfo().setName("col1").setTypeName(ColumnInfoTypeName.INT).setPosition(0L),
            new ColumnInfo()
                .setName("col2")
                .setTypeName(ColumnInfoTypeName.STRING)
                .setPosition(1L));
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(0L)
            .setTotalRowCount(0L)
            .setSchema(new ResultSchema().setColumns(columns).setColumnCount(2L));
    ResultData resultData = new ResultData().setExternalLinks(new ArrayList<>());
    ArrowResult result = new ArrowResult(resultManifest, resultData, STATEMENT_ID, session);

    assertFalse(result.hasNext());
    assertFalse(result.next());
    assertEquals(0, result.getRowCount());
    assertEquals(0, result.getChunkCount());
    assertNull(result.getArrowMetadata());
    result.close();
  }

  @Test
  public void testEmptyResultWithNullExternalLinks() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, new Properties());
    when(session.getConnectionContext()).thenReturn(connectionContext);
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(0L)
            .setTotalRowCount(0L)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));
    ResultData resultData = new ResultData();
    ArrowResult result = new ArrowResult(resultManifest, resultData, STATEMENT_ID, session);

    assertFalse(result.hasNext());
    assertFalse(result.next());
    assertEquals(0, result.getRowCount());
    result.close();
    assertFalse(result.hasNext());
  }

  @Test
  public void testEmptyResultRepeatedNextReturnsFalse() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, new Properties());
    when(session.getConnectionContext()).thenReturn(connectionContext);
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(0L)
            .setTotalRowCount(0L)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));
    ResultData resultData = new ResultData().setExternalLinks(new ArrayList<>());
    ArrowResult result = new ArrowResult(resultManifest, resultData, STATEMENT_ID, session);

    for (int i = 0; i < 5; i++) {
      assertFalse(result.hasNext());
      assertFalse(result.next());
    }
    result.close();
  }

  @Test
  public void testIteration() throws Exception {
    // Arrange
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount((long) this.numberOfChunks)
            .setTotalRowCount(this.numberOfChunks * 110L)
            .setTotalByteCount(1000L)
            .setResultCompression(CompressionCodec.NONE)
            .setChunks(this.chunkInfos)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));

    ResultData resultData = new ResultData().setExternalLinks(getChunkLinks(0L, 0L, false));

    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, new Properties());
    DatabricksSession session = new DatabricksSession(connectionContext, mockedSdkClient);
    setupMockResponse();
    setupResultChunkMocks();
    when(mockHttpClient.execute(isA(HttpUriRequest.class), eq(true))).thenReturn(httpResponse);

    ArrowResult result =
        new ArrowResult(resultManifest, resultData, STATEMENT_ID, session, mockHttpClient);

    // Act & Assert
    for (int i = 0; i < this.numberOfChunks; ++i) {
      // Since the first row of the chunk is null
      for (int j = 0; j < (this.rowsInChunk); ++j) {
        assertTrue(result.hasNext());
        assertTrue(result.next());
      }
    }
    assertFalse(result.hasNext());
    assertFalse(result.next());
  }

  @Test
  public void testCloudFetchArrow() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, new Properties());
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(metadataResp.getSchema()).thenReturn(TEST_TABLE_SCHEMA);
    TSparkArrowResultLink resultLink = new TSparkArrowResultLink().setFileLink(TEST_STRING);
    when(resultData.getResultLinks()).thenReturn(Collections.singletonList(resultLink));
    when(fetchResultsResp.getResults()).thenReturn(resultData);
    when(fetchResultsResp.getResultSetMetadata()).thenReturn(metadataResp);
    when(parentStatement.getStatementId()).thenReturn(STATEMENT_ID);
    ArrowResult result =
        new ArrowResult(fetchResultsResp, parentStatement, session, mockHttpClient);
    assertEquals(-1, result.getCurrentRow());
    assertTrue(result.hasNext());
    assertDoesNotThrow(result::close);
    assertFalse(result.hasNext());
  }

  @Test
  public void testGetObject() throws Exception {
    // Arrange
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount((long) this.numberOfChunks)
            .setTotalRowCount(this.numberOfChunks * 110L)
            .setTotalByteCount(1000L)
            .setResultCompression(CompressionCodec.NONE)
            .setChunks(this.chunkInfos)
            .setSchema(
                new ResultSchema()
                    .setColumns(
                        ImmutableList.of(
                            new ColumnInfo().setTypeName(ColumnInfoTypeName.INT),
                            new ColumnInfo().setTypeName(ColumnInfoTypeName.DOUBLE)))
                    .setColumnCount(2L));

    ResultData resultData = new ResultData().setExternalLinks(getChunkLinks(0L, 0L, false));

    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, new Properties());
    DatabricksSession session = new DatabricksSession(connectionContext, mockedSdkClient);

    setupMockResponse();
    when(mockHttpClient.execute(isA(HttpUriRequest.class), eq(true))).thenReturn(httpResponse);

    ArrowResult result =
        new ArrowResult(resultManifest, resultData, STATEMENT_ID, session, mockHttpClient);

    result.next();
    Object objectInFirstColumn = result.getObject(0);
    Object objectInSecondColumn = result.getObject(1);

    assertInstanceOf(Integer.class, objectInFirstColumn);
    assertInstanceOf(Double.class, objectInSecondColumn);
  }

  @Test
  public void testGetObjectOutOfRangeColumnThrowsSqlException() throws Exception {
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount((long) this.numberOfChunks)
            .setTotalRowCount(this.numberOfChunks * 110L)
            .setTotalByteCount(1000L)
            .setResultCompression(CompressionCodec.NONE)
            .setChunks(this.chunkInfos)
            .setSchema(
                new ResultSchema()
                    .setColumns(
                        ImmutableList.of(
                            new ColumnInfo().setTypeName(ColumnInfoTypeName.INT),
                            new ColumnInfo().setTypeName(ColumnInfoTypeName.DOUBLE)))
                    .setColumnCount(2L));

    ResultData resultData = new ResultData().setExternalLinks(getChunkLinks(0L, 0L, false));

    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, new Properties());
    DatabricksSession session = new DatabricksSession(connectionContext, mockedSdkClient);

    setupMockResponse();
    when(mockHttpClient.execute(isA(HttpUriRequest.class), eq(true))).thenReturn(httpResponse);

    ArrowResult result =
        new ArrowResult(resultManifest, resultData, STATEMENT_ID, session, mockHttpClient);
    result.next();

    // An out-of-range column index must throw a spec-compliant DatabricksSQLException, not a raw
    // java.lang.IndexOutOfBoundsException (JDBC contract; matches the Thrift/inline result impls).
    DatabricksSQLException tooHigh =
        assertThrows(DatabricksSQLException.class, () -> result.getObject(5));
    assertEquals("INVALID_STATE", tooHigh.getSQLState());
    assertTrue(tooHigh.getMessage().contains("Column index out of bounds"));

    DatabricksSQLException negative =
        assertThrows(DatabricksSQLException.class, () -> result.getObject(-1));
    assertEquals("INVALID_STATE", negative.getSQLState());
  }

  @Test
  public void testComplexTypeHandling() {
    assertTrue(ArrowResult.isComplexType(ColumnInfoTypeName.ARRAY));
    assertTrue(ArrowResult.isComplexType(ColumnInfoTypeName.MAP));
    assertTrue(ArrowResult.isComplexType(ColumnInfoTypeName.STRUCT));

    // Geospatial types are NOT complex types — they have independent handling
    assertFalse(ArrowResult.isComplexType(ColumnInfoTypeName.GEOMETRY));
    assertFalse(ArrowResult.isComplexType(ColumnInfoTypeName.GEOGRAPHY));

    // Geospatial type check is separate
    assertTrue(ArrowResult.isGeospatialType(ColumnInfoTypeName.GEOMETRY));
    assertTrue(ArrowResult.isGeospatialType(ColumnInfoTypeName.GEOGRAPHY));
    assertFalse(ArrowResult.isGeospatialType(ColumnInfoTypeName.ARRAY));

    // Non-complex types should return false
    assertFalse(ArrowResult.isComplexType(ColumnInfoTypeName.INT));
    assertFalse(ArrowResult.isComplexType(ColumnInfoTypeName.STRING));
    assertFalse(ArrowResult.isComplexType(ColumnInfoTypeName.DOUBLE));
    assertFalse(ArrowResult.isComplexType(ColumnInfoTypeName.BOOLEAN));
    assertFalse(ArrowResult.isComplexType(ColumnInfoTypeName.TIMESTAMP));
  }

  @Test
  public void testGeospatialTypeHandling() {
    // Geospatial types should return true
    assertTrue(ArrowResult.isGeospatialType(ColumnInfoTypeName.GEOMETRY));
    assertTrue(ArrowResult.isGeospatialType(ColumnInfoTypeName.GEOGRAPHY));

    // Non-geospatial types should return false
    assertFalse(ArrowResult.isGeospatialType(ColumnInfoTypeName.ARRAY));
    assertFalse(ArrowResult.isGeospatialType(ColumnInfoTypeName.MAP));
    assertFalse(ArrowResult.isGeospatialType(ColumnInfoTypeName.STRUCT));
    assertFalse(ArrowResult.isGeospatialType(ColumnInfoTypeName.INT));
    assertFalse(ArrowResult.isGeospatialType(ColumnInfoTypeName.STRING));
    assertFalse(ArrowResult.isGeospatialType(ColumnInfoTypeName.DOUBLE));
    assertFalse(ArrowResult.isGeospatialType(ColumnInfoTypeName.BOOLEAN));
    assertFalse(ArrowResult.isGeospatialType(ColumnInfoTypeName.TIMESTAMP));
  }

  private List<ExternalLink> getChunkLinks(long chunkIndex, long chunkRowOffset, boolean isLast) {
    List<ExternalLink> chunkLinks = new ArrayList<>();
    ExternalLink chunkLink =
        new ExternalLink()
            .setChunkIndex(chunkIndex)
            .setRowOffset(chunkRowOffset)
            .setExternalLink(CHUNK_URL_PREFIX + chunkIndex)
            .setExpiration(Instant.now().plusSeconds(3600L).toString())
            .setRowOffset(chunkIndex * this.rowsInChunk)
            .setRowCount(this.rowsInChunk);
    if (!isLast) {
      chunkLink.setNextChunkIndex(chunkIndex + 1);
    }
    chunkLinks.add(chunkLink);
    return chunkLinks;
  }

  private void setupChunks() {
    for (int i = 0; i < this.numberOfChunks; ++i) {
      BaseChunkInfo chunkInfo =
          new BaseChunkInfo()
              .setChunkIndex((long) i)
              .setByteCount(1000L)
              .setRowOffset(i * 110L)
              .setRowCount(this.rowsInChunk);
      this.chunkInfos.add(chunkInfo);
    }
  }

  private void setupMockResponse() throws Exception {
    Schema schema = createTestSchema();
    Object[][] testData = createTestData(schema, (int) this.rowsInChunk);
    File arrowFile =
        createTestArrowFile("TestFile", schema, testData, new RootAllocator(Integer.MAX_VALUE));

    when(httpResponse.getEntity()).thenReturn(httpEntity);
    when(httpResponse.getStatusLine()).thenReturn(mockedStatusLine);
    when(mockedStatusLine.getStatusCode()).thenReturn(200);
    when(httpEntity.getContent()).thenAnswer(invocation -> new FileInputStream(arrowFile));
  }

  private void setupResultChunkMocks() throws DatabricksSQLException {
    for (int chunkIndex = 1; chunkIndex < numberOfChunks; chunkIndex++) {
      boolean isLastChunk = (chunkIndex == (numberOfChunks - 1));
      long chunkRowOffset = chunkInfos.get(chunkIndex).getRowOffset();
      when(mockedSdkClient.getResultChunks(STATEMENT_ID, chunkIndex, chunkRowOffset))
          .thenReturn(
              buildChunkLinkFetchResult(getChunkLinks(chunkIndex, chunkRowOffset, isLastChunk)));
    }
  }

  private ChunkLinkFetchResult buildChunkLinkFetchResult(List<ExternalLink> links) {
    if (links == null || links.isEmpty()) {
      return ChunkLinkFetchResult.endOfStream();
    }

    ExternalLink lastLink = links.get(links.size() - 1);
    boolean hasMore = lastLink.getNextChunkIndex() != null;
    long nextFetchIndex = hasMore ? lastLink.getNextChunkIndex() : -1;
    long nextRowOffset = lastLink.getRowOffset() + lastLink.getRowCount();

    return ChunkLinkFetchResult.of(links, hasMore, nextFetchIndex, nextRowOffset);
  }

  private File createTestArrowFile(
      String fileName, Schema schema, Object[][] testData, RootAllocator allocator)
      throws IOException {
    int rowsInRecordBatch = 20;
    File file = new File(fileName);
    int cols = testData.length;
    int rows = testData[0].length;
    try (VectorSchemaRoot vectorSchemaRoot = VectorSchemaRoot.create(schema, allocator);
        ArrowWriter writer =
            new ArrowStreamWriter(
                vectorSchemaRoot,
                new DictionaryProvider.MapDictionaryProvider(),
                new FileOutputStream(file))) {
      writer.start();
      for (int j = 0; j < rows; j += rowsInRecordBatch) {
        int rowsToAddToRecordBatch = min(rowsInRecordBatch, rows - j);
        vectorSchemaRoot.setRowCount(rowsToAddToRecordBatch);
        for (int i = 0; i < cols; i++) {
          Types.MinorType type =
              Types.getMinorTypeForArrowType(schema.getFields().get(i).getType());
          FieldVector fieldVector = vectorSchemaRoot.getFieldVectors().get(i);
          if (type.equals(Types.MinorType.INT)) {
            IntVector intVector = (IntVector) fieldVector;
            intVector.setInitialCapacity(rowsToAddToRecordBatch);
            for (int k = 0; k < rowsToAddToRecordBatch; k++) {
              intVector.set(k, 1, (int) testData[i][j + k]);
            }
          } else if (type.equals(Types.MinorType.FLOAT8)) {
            Float8Vector float8Vector = (Float8Vector) fieldVector;
            float8Vector.setInitialCapacity(rowsToAddToRecordBatch);
            for (int currentRow = 0; currentRow < rowsToAddToRecordBatch; currentRow++) {
              float8Vector.set(currentRow, 1, (double) testData[i][j + currentRow]);
            }
          }
          fieldVector.setValueCount(rowsToAddToRecordBatch);
        }
        writer.writeBatch();
      }
    }
    return file;
  }

  private Schema createTestSchema() {
    List<Field> fieldList = new ArrayList<>();
    FieldType fieldType1 = new FieldType(false, Types.MinorType.INT.getType(), null);
    FieldType fieldType2 = new FieldType(false, Types.MinorType.FLOAT8.getType(), null);
    fieldList.add(new Field("Field1", fieldType1, null));
    fieldList.add(new Field("Field2", fieldType2, null));
    return new Schema(fieldList);
  }

  @Test
  public void testGeospatialSupportDisabledRequestsStringForBothTypes() throws Exception {
    Properties props = new Properties();
    props.setProperty("EnableComplexDatatypeSupport", "1");
    props.setProperty("EnableGeoSpatialSupport", "0");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);
    when(session.getConnectionContext()).thenReturn(connectionContext);

    ArrowResultChunkIterator chunkIterator = mock(ArrowResultChunkIterator.class);
    ColumnInfo geometryInfo =
        new ColumnInfo()
            .setName("geometry_col")
            .setTypeText("GEOMETRY(3857)")
            .setTypeName(ColumnInfoTypeName.GEOMETRY);
    ColumnInfo geographyInfo =
        new ColumnInfo()
            .setName("geography_col")
            .setTypeText("GEOGRAPHY(4326)")
            .setTypeName(ColumnInfoTypeName.GEOGRAPHY);
    when(chunkIterator.getColumnObjectAtCurrentRow(
            0, ColumnInfoTypeName.STRING, "STRING", geometryInfo))
        .thenReturn("SRID=3857;POINT(1 2)");
    when(chunkIterator.getColumnObjectAtCurrentRow(
            1, ColumnInfoTypeName.STRING, "STRING", geographyInfo))
        .thenReturn("SRID=4326;POINT(3 4)");

    assertEquals(
        "SRID=3857;POINT(1 2)",
        ArrowResult.getObjectWithComplexTypeHandling(
            session,
            chunkIterator,
            0,
            ColumnInfoTypeName.GEOMETRY,
            "STRUCT<srid:INT,wkb:BINARY>",
            geometryInfo));
    assertEquals(
        "SRID=4326;POINT(3 4)",
        ArrowResult.getObjectWithComplexTypeHandling(
            session,
            chunkIterator,
            1,
            ColumnInfoTypeName.GEOGRAPHY,
            "STRUCT<srid:INT,wkb:BINARY>",
            geographyInfo));
    verify(chunkIterator)
        .getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.STRING, "STRING", geometryInfo);
    verify(chunkIterator)
        .getColumnObjectAtCurrentRow(1, ColumnInfoTypeName.STRING, "STRING", geographyInfo);
  }

  @Test
  public void testGeospatialSupportEnabledRequestsNativeTypes() throws Exception {
    Properties props = new Properties();
    props.setProperty("EnableGeoSpatialSupport", "1");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);
    when(session.getConnectionContext()).thenReturn(connectionContext);

    ArrowResultChunkIterator chunkIterator = mock(ArrowResultChunkIterator.class);
    ColumnInfo geometryInfo =
        new ColumnInfo().setTypeName(ColumnInfoTypeName.GEOMETRY).setTypeText("GEOMETRY(3857)");
    ColumnInfo geographyInfo =
        new ColumnInfo().setTypeName(ColumnInfoTypeName.GEOGRAPHY).setTypeText("GEOGRAPHY(4326)");
    DatabricksGeometry geometry = new DatabricksGeometry("POINT(1 2)", 3857);
    DatabricksGeography geography = new DatabricksGeography("POINT(3 4)", 4326);
    String arrowMetadata = "STRUCT<srid:INT,wkb:BINARY>";
    when(chunkIterator.getColumnObjectAtCurrentRow(
            0, ColumnInfoTypeName.GEOMETRY, arrowMetadata, geometryInfo))
        .thenReturn(geometry);
    when(chunkIterator.getColumnObjectAtCurrentRow(
            1, ColumnInfoTypeName.GEOGRAPHY, arrowMetadata, geographyInfo))
        .thenReturn(geography);

    assertSame(
        geometry,
        ArrowResult.getObjectWithComplexTypeHandling(
            session, chunkIterator, 0, ColumnInfoTypeName.GEOMETRY, arrowMetadata, geometryInfo));
    assertSame(
        geography,
        ArrowResult.getObjectWithComplexTypeHandling(
            session, chunkIterator, 1, ColumnInfoTypeName.GEOGRAPHY, arrowMetadata, geographyInfo));
  }

  @Test
  public void testNestedGeospatialUsesConfiguredRepresentation() throws Exception {
    String metadata = "STRUCT<geom:GEOMETRY(ANY)>";
    ColumnInfo columnInfo =
        new ColumnInfo().setTypeName(ColumnInfoTypeName.STRUCT).setTypeText(metadata);
    ArrowResultChunkIterator chunkIterator = mock(ArrowResultChunkIterator.class);

    Properties nativeProps = new Properties();
    nativeProps.setProperty("EnableComplexDatatypeSupport", "1");
    nativeProps.setProperty("EnableGeoSpatialSupport", "1");
    when(session.getConnectionContext())
        .thenReturn(DatabricksConnectionContextFactory.create(JDBC_URL, nativeProps));
    DatabricksGeometry geometry = new DatabricksGeometry("POINT(1 2)", 3857);
    DatabricksStruct nativeStruct = new DatabricksStruct(Map.of("geom", geometry), metadata);
    when(chunkIterator.getColumnObjectAtCurrentRow(
            0, ColumnInfoTypeName.STRUCT, metadata, columnInfo, true))
        .thenReturn(nativeStruct);

    assertSame(
        nativeStruct,
        ArrowResult.getObjectWithComplexTypeHandling(
            session, chunkIterator, 0, ColumnInfoTypeName.STRUCT, metadata, columnInfo));

    Properties stringProps = new Properties();
    stringProps.setProperty("EnableComplexDatatypeSupport", "1");
    stringProps.setProperty("EnableGeoSpatialSupport", "0");
    when(session.getConnectionContext())
        .thenReturn(DatabricksConnectionContextFactory.create(JDBC_URL, stringProps));
    DatabricksStruct stringStruct =
        new DatabricksStruct(Map.of("geom", geometry.toString()), metadata);
    when(chunkIterator.getColumnObjectAtCurrentRow(
            0, ColumnInfoTypeName.STRUCT, metadata, columnInfo, false))
        .thenReturn(stringStruct);

    assertSame(
        stringStruct,
        ArrowResult.getObjectWithComplexTypeHandling(
            session, chunkIterator, 0, ColumnInfoTypeName.STRUCT, metadata, columnInfo));
  }

  @Test
  public void testNestedGeospatialReturnsOuterStringWhenComplexSupportDisabled() throws Exception {
    Properties props = new Properties();
    props.setProperty("EnableComplexDatatypeSupport", "0");
    props.setProperty("EnableGeoSpatialSupport", "1");
    when(session.getConnectionContext())
        .thenReturn(DatabricksConnectionContextFactory.create(JDBC_URL, props));

    String metadata = "STRUCT<geom:GEOMETRY(3857)>";
    ColumnInfo columnInfo =
        new ColumnInfo().setTypeName(ColumnInfoTypeName.STRUCT).setTypeText(metadata);
    ArrowResultChunkIterator chunkIterator = mock(ArrowResultChunkIterator.class);
    when(chunkIterator.getComplexParser(0, true)).thenReturn(new ComplexDataTypeParser());
    when(chunkIterator.getColumnObjectAtCurrentRow(
            0, ColumnInfoTypeName.STRING, "STRING", columnInfo))
        .thenReturn("{\"geom\":\"SRID=3857;POINT(1 2)\"}");

    assertEquals(
        "{\"geom\":\"SRID=3857;POINT(1 2)\"}",
        ArrowResult.getObjectWithComplexTypeHandling(
            session, chunkIterator, 0, ColumnInfoTypeName.STRUCT, metadata, columnInfo));
  }

  @Test
  public void testNestedGeospatialPreservesBinaryWhenComplexSupportDisabled() throws Exception {
    Properties props = new Properties();
    props.setProperty("EnableComplexDatatypeSupport", "0");
    props.setProperty("EnableGeoSpatialSupport", "1");
    when(session.getConnectionContext())
        .thenReturn(DatabricksConnectionContextFactory.create(JDBC_URL, props));

    String metadata = "STRUCT<geom:GEOMETRY(4326),blob:BINARY>";
    ColumnInfo columnInfo =
        new ColumnInfo().setTypeName(ColumnInfoTypeName.STRUCT).setTypeText(metadata);
    ArrowResultChunkIterator chunkIterator = mock(ArrowResultChunkIterator.class);
    when(chunkIterator.getComplexParser(0, true)).thenReturn(new ComplexDataTypeParser());
    when(chunkIterator.getColumnObjectAtCurrentRow(
            0, ColumnInfoTypeName.STRING, "STRING", columnInfo))
        .thenReturn("{\"geom\":\"SRID=4326;POINT(1 2)\",\"blob\":\"QUJD\"}");

    String result =
        (String)
            ArrowResult.getObjectWithComplexTypeHandling(
                session, chunkIterator, 0, ColumnInfoTypeName.STRUCT, metadata, columnInfo);

    assertEquals("{\"geom\":\"SRID=4326;POINT(1 2)\",\"blob\":\"QUJD\"}", result);
    assertFalse(result.contains("[B@"));
  }

  @Test
  public void testNestedGeospatialDoesNotChangeOtherScalarRepresentations() throws Exception {
    String scalarTypes = "d:DECIMAL(38,18),day:DATE,ts:TIMESTAMP,ntz:TIMESTAMP_NTZ,blob:BINARY";
    String scalarJson =
        "\"d\":12345678901234567890.123456789012345678,\"day\":19723,"
            + "\"ts\":1704067200123456,\"ntz\":[2024,1,1,0,0,0,123456000],\"blob\":\"QUJD\"";
    for (String flag : new String[] {"0", "1"}) {
      Properties props = new Properties();
      props.setProperty("EnableComplexDatatypeSupport", "0");
      props.setProperty("EnableGeoSpatialSupport", flag);
      when(session.getConnectionContext())
          .thenReturn(DatabricksConnectionContextFactory.create(JDBC_URL, props));
      for (boolean includeGeo : new boolean[] {false, true}) {
        String metadata = "STRUCT<" + scalarTypes + (includeGeo ? ",g:GEOMETRY(4326)>" : ">");
        // Raw wire WKB for POINT(1 2), independent of the driver's writer.
        String geoJson = ",\"g\":{\"srid\":4326,\"wkb\":\"AQEAAAAAAAAAAADwPwAAAAAAAABA\"}";
        String raw = "{" + scalarJson + (includeGeo ? geoJson : "") + "}";
        ColumnInfo info =
            new ColumnInfo().setTypeName(ColumnInfoTypeName.STRUCT).setTypeText(metadata);
        ArrowResultChunkIterator iterator = mock(ArrowResultChunkIterator.class);
        when(iterator.getComplexParser(0, true)).thenReturn(new ComplexDataTypeParser());
        when(iterator.getColumnObjectAtCurrentRow(0, ColumnInfoTypeName.STRING, "STRING", info))
            .thenReturn(raw);
        assertEquals(
            "{" + scalarJson + (includeGeo ? ",\"g\":\"SRID=4326;POINT(1 2)\"" : "") + "}",
            ArrowResult.getObjectWithComplexTypeHandling(
                session, iterator, 0, ColumnInfoTypeName.STRUCT, metadata, info));
      }
    }
  }

  @Test
  public void testGeospatialEnabledIndependentlyOfComplexDatatype() throws Exception {
    // Geospatial can be enabled with or without complex datatype support
    Properties props = new Properties();
    props.setProperty("EnableComplexDatatypeSupport", "1");
    props.setProperty("EnableGeoSpatialSupport", "1");
    IDatabricksConnectionContext ctx1 = DatabricksConnectionContextFactory.create(JDBC_URL, props);
    assertTrue(ctx1.isComplexDatatypeSupportEnabled());
    assertTrue(ctx1.isGeoSpatialSupportEnabled());

    // Geospatial enabled without complex datatypes
    Properties props2 = new Properties();
    props2.setProperty("EnableComplexDatatypeSupport", "0");
    props2.setProperty("EnableGeoSpatialSupport", "1");
    IDatabricksConnectionContext ctx2 = DatabricksConnectionContextFactory.create(JDBC_URL, props2);
    assertFalse(ctx2.isComplexDatatypeSupportEnabled());
    assertTrue(ctx2.isGeoSpatialSupportEnabled());
  }

  @Test
  public void testGeospatialSupportIndependentOfComplexDatatypeSupport() throws Exception {
    // Geospatial support is independent of complex datatype support — can be enabled alone
    Properties props = new Properties();
    props.setProperty("EnableComplexDatatypeSupport", "0");
    props.setProperty("EnableGeoSpatialSupport", "1");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);

    assertFalse(connectionContext.isComplexDatatypeSupportEnabled());
    assertTrue(connectionContext.isGeoSpatialSupportEnabled());
  }

  @Test
  public void testNullComplexTypeWithComplexDatatypeSupportDisabled() throws Exception {
    // Setup connection context with complex datatype support disabled
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, new Properties());
    when(session.getConnectionContext()).thenReturn(connectionContext);
    // Complex datatype support is disabled by default

    // Create result manifest with a struct column
    List<ColumnInfo> columnInfos = new ArrayList<>();
    columnInfos.add(
        new ColumnInfo()
            .setPosition(0L)
            .setName("struct_col")
            .setTypeName(ColumnInfoTypeName.STRUCT));

    ResultSchema schema = new ResultSchema().setColumns(columnInfos).setColumnCount(1L);

    ResultManifest resultManifest =
        new ResultManifest().setTotalChunkCount(0L).setTotalRowCount(1L).setSchema(schema);

    ResultData resultData = new ResultData().setExternalLinks(new ArrayList<>());

    ArrowResult result = new ArrowResult(resultManifest, resultData, STATEMENT_ID, session);

    // Verify no exception is thrown when closing
    assertDoesNotThrow(result::close);
  }

  // ==================== StreamingChunkProvider Instantiation Tests ====================

  @Test
  public void testStreamingChunkProviderEnabledForSeaResult() throws Exception {
    // Enable StreamingChunkProvider via connection property
    Properties props = new Properties();
    props.setProperty("EnableStreamingChunkProvider", "1");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);

    assertTrue(
        connectionContext.isStreamingChunkProviderEnabled(),
        "StreamingChunkProvider should be enabled via property");

    DatabricksSession localSession = new DatabricksSession(connectionContext, mockedSdkClient);

    // Setup result manifest with external links (triggers remote chunk provider path)
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(1L)
            .setTotalRowCount(110L)
            .setTotalByteCount(1000L)
            .setResultCompression(CompressionCodec.NONE)
            .setChunks(this.chunkInfos.subList(0, 1))
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));

    ResultData localResultData = new ResultData().setExternalLinks(getChunkLinks(0L, 0L, true));

    setupMockResponse();
    when(mockHttpClient.execute(isA(HttpUriRequest.class), eq(true))).thenReturn(httpResponse);

    ArrowResult result =
        new ArrowResult(
            resultManifest, localResultData, STATEMENT_ID, localSession, mockHttpClient);

    // Verify result was created successfully with StreamingChunkProvider
    assertNotNull(result);
    assertTrue(result.hasNext(), "Result should have data");
    assertTrue(result.next());
    assertDoesNotThrow(result::close);
  }

  @Test
  public void testStreamingChunkProviderDisabledUsesRemoteChunkProvider() throws Exception {
    // Default properties - StreamingChunkProvider disabled
    Properties props = new Properties();
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);

    assertFalse(
        connectionContext.isStreamingChunkProviderEnabled(),
        "StreamingChunkProvider should be disabled by default");

    DatabricksSession localSession = new DatabricksSession(connectionContext, mockedSdkClient);

    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(1L)
            .setTotalRowCount(110L)
            .setTotalByteCount(1000L)
            .setResultCompression(CompressionCodec.NONE)
            .setChunks(this.chunkInfos.subList(0, 1))
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));

    ResultData localResultData = new ResultData().setExternalLinks(getChunkLinks(0L, 0L, true));

    setupMockResponse();
    when(mockHttpClient.execute(isA(HttpUriRequest.class), eq(true))).thenReturn(httpResponse);

    ArrowResult result =
        new ArrowResult(
            resultManifest, localResultData, STATEMENT_ID, localSession, mockHttpClient);

    // Verify result was created successfully with RemoteChunkProvider
    assertNotNull(result);
    assertTrue(result.hasNext(), "Result should have data");
    assertTrue(result.next());
    assertDoesNotThrow(result::close);
  }

  @Test
  public void testApcArrowBatchExternalLinksForceStreamingChunkProvider() throws Exception {
    Properties props = new Properties();
    props.setProperty("UseBoundedSeaApi", "0");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(CLUSTER_JDBC_URL, props);
    assertFalse(connectionContext.isBoundedSeaApiEnabled());
    DatabricksSession localSession = new DatabricksSession(connectionContext, mockedSdkClient);
    ResultManifest resultManifest =
        new ResultManifest()
            .setFormat(Format.ARROW_BATCH)
            .setResultCompression(CompressionCodec.NONE)
            .setSchema(
                new ResultSchema()
                    .setColumns(
                        ImmutableList.of(
                            new ColumnInfo().setTypeName(ColumnInfoTypeName.INT),
                            new ColumnInfo().setTypeName(ColumnInfoTypeName.DOUBLE)))
                    .setColumnCount(2L));
    ResultData resultData = new ResultData().setExternalLinks(getChunkLinks(0L, 0L, false));
    setupMockResponse();
    when(mockHttpClient.execute(isA(HttpUriRequest.class), eq(true))).thenReturn(httpResponse);
    // The first link points at chunk 1; the continuation fetch returns the final link.
    when(mockedSdkClient.getResultChunks(STATEMENT_ID, 1L, rowsInChunk))
        .thenReturn(buildChunkLinkFetchResult(getChunkLinks(1L, rowsInChunk, true)));

    ArrowResult result =
        new ArrowResult(resultManifest, resultData, STATEMENT_ID, localSession, mockHttpClient);
    try {
      assertInstanceOf(StreamingChunkProvider.class, result.getChunkProvider());
      long rows = 0;
      while (result.next()) {
        assertInstanceOf(Integer.class, result.getObject(0));
        assertInstanceOf(Double.class, result.getObject(1));
        rows++;
      }
      assertEquals(rowsInChunk * 2, rows);
      verify(mockedSdkClient).getResultChunks(STATEMENT_ID, 1L, rowsInChunk);
    } finally {
      result.close();
    }
  }

  @Test
  public void testApcArrowBatchIgnoresZeroTotalChunkCount() throws Exception {
    Properties props = new Properties();
    props.setProperty("UseBoundedSeaApi", "0");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(CLUSTER_JDBC_URL, props);
    DatabricksSession localSession = new DatabricksSession(connectionContext, mockedSdkClient);
    ResultManifest resultManifest =
        new ResultManifest()
            .setFormat(Format.ARROW_BATCH)
            .setTotalChunkCount(0L)
            .setResultCompression(CompressionCodec.NONE)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));
    ResultData resultData = new ResultData().setExternalLinks(getChunkLinks(0L, 0L, false));

    ArrowResult result =
        new ArrowResult(resultManifest, resultData, STATEMENT_ID, localSession, mockHttpClient);
    try {
      assertInstanceOf(StreamingChunkProvider.class, result.getChunkProvider());
    } finally {
      result.close();
    }
  }

  @Test
  public void testArrowStreamAttachmentRetainsPrecedenceOverExternalLinks() throws Exception {
    Properties props = new Properties();
    props.setProperty("UseBoundedSeaApi", "0");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);
    DatabricksSession localSession = new DatabricksSession(connectionContext, mockedSdkClient);
    ResultManifest resultManifest =
        new ResultManifest()
            .setFormat(Format.ARROW_STREAM)
            .setTotalRowCount(2L)
            .setResultCompression(CompressionCodec.NONE)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));
    ResultData resultData = new ResultData();
    resultData.setAttachment(TemporalArrowTestData.create());
    resultData.setExternalLinks(getChunkLinks(0L, 0L, false));

    ArrowResult result =
        new ArrowResult(resultManifest, resultData, STATEMENT_ID, localSession, mockHttpClient);
    try {
      assertInstanceOf(InlineChunkProvider.class, result.getChunkProvider());
    } finally {
      result.close();
    }
  }

  @Test
  public void testStreamingChunkProviderEnabledForThriftResult() throws Exception {
    // Enable StreamingChunkProvider via connection property
    Properties props = new Properties();
    props.setProperty("EnableStreamingChunkProvider", "1");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);

    assertTrue(
        connectionContext.isStreamingChunkProviderEnabled(),
        "StreamingChunkProvider should be enabled via property");

    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(metadataResp.getSchema()).thenReturn(TEST_TABLE_SCHEMA);

    // Create result links for cloud fetch path (non-inline)
    TSparkArrowResultLink resultLink =
        new TSparkArrowResultLink()
            .setFileLink("http://test-url/chunk-0")
            .setStartRowOffset(0L)
            .setRowCount(100L)
            .setExpiryTime(
                java.time.Instant.now().plusSeconds(3600).toEpochMilli()); // 1 hour from now
    when(resultData.getResultLinks()).thenReturn(Collections.singletonList(resultLink));
    when(fetchResultsResp.getResults()).thenReturn(resultData);
    when(fetchResultsResp.getResultSetMetadata()).thenReturn(metadataResp);
    when(parentStatement.getStatementId()).thenReturn(STATEMENT_ID);

    setupMockResponse();
    when(mockHttpClient.execute(isA(HttpUriRequest.class), eq(true))).thenReturn(httpResponse);

    ArrowResult result =
        new ArrowResult(fetchResultsResp, parentStatement, session, mockHttpClient);

    // Verify result was created successfully with StreamingChunkProvider for Thrift
    assertNotNull(result);
    assertTrue(result.hasNext(), "Result should have data");
    assertTrue(result.next());
    assertDoesNotThrow(result::close);
  }

  private Object[][] createTestData(Schema schema, int rows) {
    int cols = schema.getFields().size();
    Object[][] data = new Object[cols][rows];
    for (int i = 0; i < cols; i++) {
      Types.MinorType type = Types.getMinorTypeForArrowType(schema.getFields().get(i).getType());
      if (type.equals(Types.MinorType.INT)) {
        for (int j = 0; j < rows; j++) {
          data[i][j] = random.nextInt();
        }
      } else if (type.equals(Types.MinorType.FLOAT8)) {
        for (int j = 0; j < rows; j++) {
          data[i][j] = random.nextDouble();
        }
      }
    }
    return data;
  }

  // ==================== End of Stream Conversion Tests ====================

  @Test
  public void testSeaEmptyLinksWithZeroChunkCountReturnsEndOfStream() throws Exception {
    // Enable StreamingChunkProvider
    Properties props = new Properties();
    props.setProperty("EnableStreamingChunkProvider", "1");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);

    assertTrue(connectionContext.isStreamingChunkProviderEnabled());

    DatabricksSession localSession = new DatabricksSession(connectionContext, mockedSdkClient);

    // Create result manifest with zero chunks and empty external links
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(0L)
            .setTotalRowCount(0L)
            .setResultCompression(CompressionCodec.NONE)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));

    ResultData localResultData = new ResultData().setExternalLinks(new ArrayList<>());

    // Should create result successfully with end-of-stream signal
    ArrowResult result =
        new ArrowResult(
            resultManifest, localResultData, STATEMENT_ID, localSession, mockHttpClient);

    assertNotNull(result);
    assertFalse(result.hasNext(), "Empty result should have no data");
    assertDoesNotThrow(result::close);
  }

  @Test
  public void testSeaNullLinksWithZeroChunkCountReturnsEndOfStream() throws Exception {
    // Enable StreamingChunkProvider
    Properties props = new Properties();
    props.setProperty("EnableStreamingChunkProvider", "1");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);

    assertTrue(connectionContext.isStreamingChunkProviderEnabled());

    DatabricksSession localSession = new DatabricksSession(connectionContext, mockedSdkClient);

    // Create result manifest with zero chunks and null external links
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(0L)
            .setTotalRowCount(0L)
            .setResultCompression(CompressionCodec.NONE)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));

    ResultData localResultData = new ResultData().setExternalLinks(null);

    // Should create result successfully with end-of-stream signal
    ArrowResult result =
        new ArrowResult(
            resultManifest, localResultData, STATEMENT_ID, localSession, mockHttpClient);

    assertNotNull(result);
    assertFalse(result.hasNext(), "Empty result should have no data");
    assertDoesNotThrow(result::close);
  }

  /**
   * Verifies the bounded-SEA contract: an ARROW_STREAM response with external links does not rely
   * on manifest.total_chunk_count.
   */
  @Test
  public void testBoundedSeaApiUsesStreamingChunkProviderWithNullTotalChunkCount()
      throws Exception {
    Properties props = new Properties();
    props.setProperty("UseBoundedSeaApi", "1");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);

    assertTrue(
        connectionContext.isBoundedSeaApiEnabled(), "BoundedSeaApi should be enabled via property");

    DatabricksSession localSession = new DatabricksSession(connectionContext, mockedSdkClient);

    // Intentionally omit total_chunk_count (null) — bounded servers don't populate it.
    ResultManifest resultManifest =
        new ResultManifest()
            .setFormat(Format.ARROW_STREAM)
            .setTotalRowCount(110L)
            .setTotalByteCount(1000L)
            .setResultCompression(CompressionCodec.NONE)
            .setChunks(this.chunkInfos.subList(0, 1))
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));
    // total_chunk_count is null — asserting the provider is chosen without it
    assertNull(
        resultManifest.getTotalChunkCount(),
        "total_chunk_count must be null to exercise the bounded-SEA contract");

    ResultData localResultData = new ResultData().setExternalLinks(getChunkLinks(0L, 0L, true));

    setupMockResponse();
    when(mockHttpClient.execute(isA(HttpUriRequest.class), eq(true))).thenReturn(httpResponse);

    ArrowResult result =
        new ArrowResult(
            resultManifest, localResultData, STATEMENT_ID, localSession, mockHttpClient);

    // StreamingChunkProvider is selected (not RemoteChunkProvider) — iteration completes
    assertNotNull(result);
    assertTrue(result.hasNext(), "Bounded-SEA result should have data");
    assertTrue(result.next());
    assertDoesNotThrow(result::close);
  }

  @Test
  public void testApcInlineContinuationUsesPagedArrowChunkProvider() throws Exception {
    Properties props = new Properties();
    props.setProperty("UseBoundedSeaApi", "0");
    props.setProperty("EnableQueryResultDownload", "0");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(CLUSTER_JDBC_URL, props);
    assertFalse(connectionContext.isBoundedSeaApiEnabled());
    assertInlineContinuationUsesPagedArrowChunkProvider(connectionContext);
  }

  @Test
  public void testBoundedSeaApiInlineContinuationUsesPagedArrowChunkProvider() throws Exception {
    Properties props = new Properties();
    props.setProperty("UseBoundedSeaApi", "1");
    props.setProperty("EnableQueryResultDownload", "0");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);
    assertTrue(connectionContext.isBoundedSeaApiEnabled());
    assertFalse(connectionContext.isAllPurposeCluster());
    assertInlineContinuationUsesPagedArrowChunkProvider(connectionContext);
  }

  private void assertInlineContinuationUsesPagedArrowChunkProvider(
      IDatabricksConnectionContext connectionContext) throws Exception {
    DatabricksSession localSession = new DatabricksSession(connectionContext, mockedSdkClient);

    byte[] attachment = createInlineArrowAttachment();

    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(2L)
            .setTotalRowCount(rowsInChunk * 2)
            .setResultCompression(CompressionCodec.NONE)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));
    ResultData initialResultData = new ResultData();
    initialResultData.setAttachment(attachment);
    initialResultData.setRowCount(rowsInChunk);
    initialResultData.setRowOffset(0L);
    initialResultData.setNextChunkIndex(7L);
    ResultData nextResultData = new ResultData();
    nextResultData.setAttachment(attachment);
    nextResultData.setRowCount(rowsInChunk);
    nextResultData.setRowOffset(rowsInChunk);
    when(mockedSdkClient.getResultChunksData(STATEMENT_ID, 7L, rowsInChunk))
        .thenReturn(nextResultData);

    ArrowResult result =
        new ArrowResult(
            resultManifest, initialResultData, STATEMENT_ID, localSession, mockHttpClient);

    assertInstanceOf(PagedArrowChunkProvider.class, result.getChunkProvider());
    long rowCount = 0;
    while (result.next()) {
      rowCount++;
    }
    assertEquals(rowsInChunk * 2, rowCount);
    assertDoesNotThrow(result::close);
  }

  @Test
  public void testApcInlineContinuationEndsOnChunklessEmptyPage() throws Exception {
    Properties props = new Properties();
    props.setProperty("UseBoundedSeaApi", "0");
    props.setProperty("EnableQueryResultDownload", "0");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(CLUSTER_JDBC_URL, props);
    DatabricksSession localSession = new DatabricksSession(connectionContext, mockedSdkClient);

    ResultManifest resultManifest =
        new ResultManifest()
            .setResultCompression(CompressionCodec.NONE)
            .setSchema(new ResultSchema().setColumns(new ArrayList<>()).setColumnCount(0L));
    ResultData initialResultData = new ResultData();
    initialResultData.setAttachment(createInlineArrowAttachment());
    initialResultData.setRowCount(rowsInChunk);
    initialResultData.setRowOffset(0L);
    initialResultData.setNextChunkIndex(1L);
    // Zero-row continuation: proto3 JSON omits the attachment, row_count and next_chunk_index.
    when(mockedSdkClient.getResultChunksData(STATEMENT_ID, 1L, rowsInChunk))
        .thenReturn(new ResultData());

    ArrowResult result =
        new ArrowResult(
            resultManifest, initialResultData, STATEMENT_ID, localSession, mockHttpClient);

    assertInstanceOf(PagedArrowChunkProvider.class, result.getChunkProvider());
    long rowCount = 0;
    while (result.next()) {
      rowCount++;
    }
    assertEquals(rowsInChunk, rowCount);
    assertDoesNotThrow(result::close);
  }

  private byte[] createInlineArrowAttachment() throws Exception {
    Schema schema = createTestSchema();
    Object[][] testData = createTestData(schema, (int) rowsInChunk);
    try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
      File arrowFile = createTestArrowFile("InlineTestFile", schema, testData, allocator);
      byte[] attachment = Files.readAllBytes(arrowFile.toPath());
      Files.deleteIfExists(arrowFile.toPath());
      return attachment;
    }
  }

  @Test
  public void testGetTemporalObjectReadsExactValuesFromArrow() throws Exception {
    // Set explicitly so the inline-attachment path is used without a server feature-flag lookup.
    Properties props = new Properties();
    props.setProperty("UseBoundedSeaApi", "0");
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, props);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    List<ColumnInfo> columns =
        Arrays.asList(
            new ColumnInfo()
                .setPosition(0L)
                .setName("d")
                .setTypeName(ColumnInfoTypeName.DATE)
                .setTypeText("DATE"),
            new ColumnInfo()
                .setPosition(1L)
                .setName("ts")
                .setTypeName(ColumnInfoTypeName.TIMESTAMP)
                .setTypeText("TIMESTAMP"),
            new ColumnInfo().setPosition(2L).setName("ntz").setTypeText("TIMESTAMP_NTZ"),
            new ColumnInfo()
                .setPosition(3L)
                .setName("i")
                .setTypeName(ColumnInfoTypeName.INT)
                .setTypeText("INT"));
    ResultManifest resultManifest =
        new ResultManifest()
            .setTotalChunkCount(1L)
            .setTotalRowCount(2L)
            .setResultCompression(CompressionCodec.NONE)
            .setSchema(new ResultSchema().setColumns(columns).setColumnCount(4L));
    ResultData resultData = new ResultData();
    resultData.setAttachment(TemporalArrowTestData.create());

    ArrowResult result =
        new ArrowResult(resultManifest, resultData, STATEMENT_ID, session, mockHttpClient);
    try {
      assertInstanceOf(InlineChunkProvider.class, result.getChunkProvider());
      DatabricksSQLException beforeFirstRow =
          assertThrows(DatabricksSQLException.class, () -> result.getTemporalObject(0));
      assertEquals(DatabricksDriverErrorCode.INVALID_STATE.name(), beforeFirstRow.getSQLState());
      assertEquals(
          DatabricksDriverErrorCode.INVALID_STATE.getCode(), beforeFirstRow.getErrorCode());
      TemporalArrowTestData.assertRows(result);
    } finally {
      result.close();
    }
  }

  @Test
  public void testNextAcrossChunksTracksRowsAndValues() throws Exception {
    try (RootAllocator allocator = new RootAllocator()) {
      // Chunk rows are b * 1000 + r for row r of batch b; the middle chunk is empty.
      List<AbstractArrowResultChunk> chunks =
          List.of(intChunk(allocator, 3, 2, 1), intChunk(allocator, 0), intChunk(allocator, 2, 2));
      ArrowResult result = resultOverChunks(chunks);

      assertEquals(-1, result.getCurrentRow());
      assertNextRow(result, 0, 0);
      assertNextRow(result, 1, 1);
      assertNextRow(result, 2, 1000);
      // The empty middle chunk is skipped without ending iteration or consuming a row position.
      assertNextRow(result, 3, 0);
      assertNextRow(result, 4, 1);
      assertFalse(result.hasNext());
      assertFalse(result.next());
      assertFalse(result.next());
      assertEquals(4, result.getCurrentRow());
      result.close();
      chunks.forEach(AbstractArrowResultChunk::releaseChunk);
    }
  }

  @Test
  public void testNextReturnsFalseAfterCloseMidChunk() throws Exception {
    try (RootAllocator allocator = new RootAllocator()) {
      AbstractArrowResultChunk chunk = intChunk(allocator, 4, 4);
      ArrowResult result = resultOverChunks(List.of(chunk));
      assertNextRow(result, 0, 0);
      result.close();
      assertFalse(result.hasNext());
      assertFalse(result.next());
      assertEquals(0, result.getCurrentRow());
      chunk.releaseChunk();
    }
  }

  @ParameterizedTest(name = "streamingChunkProvider={0}, hasNextAtBoundary={1}")
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  public void singleBatchChunkWaitsForProducerBeforeRelease(
      boolean streamingChunkProvider, boolean hasNextAtBoundary) throws Exception {
    CountDownLatch gate = new CountDownLatch(1);
    ArrowResult result =
        thriftCloudFetchResult(
            streamingChunkProvider,
            gate,
            ArrowResultChunkTest.TestArrowStream.of(0, 2),
            ArrowResultChunkTest.TestArrowStream.of(1000, 2));
    AbstractArrowResultChunk firstChunk;
    ExecutorService consumer = Executors.newSingleThreadExecutor();
    try {
      assertNextRow(result, 0, 0);
      firstChunk = result.getChunkProvider().getChunk();
      assertNextRow(result, 1, 1);
      CompletableFuture<Void> firstChunkReady = firstChunk.getChunkReadyFuture();
      assertFalse(firstChunkReady.isDone());

      // Past its only batch, next() and hasNext() wait for chunk 0's producer instead of leaving
      // (and so releasing) chunk 0.
      int waitersBefore = firstChunkReady.getNumberOfDependents();
      Callable<Boolean> boundaryCall = hasNextAtBoundary ? result::hasNext : result::next;
      Future<Boolean> boundary = consumer.submit(boundaryCall);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!boundary.isDone() && firstChunkReady.getNumberOfDependents() <= waitersBefore) {
        assertTrue(System.nanoTime() < deadline, "the call neither returned nor waited");
        Thread.yield();
      }
      assertFalse(boundary.isDone(), "chunk 0 was left while its stream was still being parsed");
      gate.countDown();
      assertTrue(boundary.get(30, TimeUnit.SECONDS));
    } finally {
      gate.countDown();
      consumer.shutdownNow();
    }
    if (hasNextAtBoundary) {
      assertNextRow(result, 2, 1000);
    } else {
      assertEquals(2, result.getCurrentRow());
      assertEquals(1000, result.getObject(0));
    }
    assertEquals(ChunkStatus.CHUNK_RELEASED, firstChunk.getStatus());
    assertEquals(0, firstChunk.rootAllocator.getAllocatedMemory());
    assertNextRow(result, 3, 1001);
    assertFalse(result.next());
    result.close();
  }

  @ParameterizedTest(name = "streamingChunkProvider={0}")
  @ValueSource(booleans = {false, true})
  public void closeWhilePartialReleasesEarlyBatch(boolean streamingChunkProvider) throws Exception {
    CountDownLatch gate = new CountDownLatch(1);
    ArrowResult result =
        thriftCloudFetchResult(
            streamingChunkProvider, gate, ArrowResultChunkTest.TestArrowStream.of(0, 3, 3));
    AbstractArrowResultChunk chunk;
    try {
      assertNextRow(result, 0, 0);
      chunk = result.getChunkProvider().getChunk();
      assertNextRow(result, 1, 1);
      assertTrue(chunk.isPartial());

      assertDoesNotThrow(result::close);
    } finally {
      gate.countDown();
    }
    // The blocked download was cancelled by interruption, and the published batch freed.
    ExecutionException cancelled =
        assertThrows(
            ExecutionException.class, () -> chunk.getChunkReadyFuture().get(30, TimeUnit.SECONDS));
    assertInstanceOf(InterruptedIOException.class, cancelled.getCause());
    assertEquals(ChunkStatus.CHUNK_RELEASED, chunk.getStatus());
    assertEquals(0, chunk.rootAllocator.getAllocatedMemory());
    assertFalse(result.next());
  }

  /**
   * A Thrift CloudFetch result with an INT column over the given chunks, read through {@link
   * RemoteChunkProvider}, or {@link StreamingChunkProvider} if {@code streamingChunkProvider}.
   * Chunk 0's body stops after its first batch until {@code gate} opens.
   */
  private ArrowResult thriftCloudFetchResult(
      boolean streamingChunkProvider,
      CountDownLatch gate,
      ArrowResultChunkTest.TestArrowStream... chunks)
      throws Exception {
    Properties properties = new Properties();
    if (streamingChunkProvider) {
      properties.setProperty("EnableStreamingChunkProvider", "1");
    }
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, properties);
    when(session.getConnectionContext()).thenReturn(connectionContext);
    when(parentStatement.getStatementId()).thenReturn(STATEMENT_ID);
    List<TSparkArrowResultLink> links = new ArrayList<>();
    Map<String, CloseableHttpResponse> responses = new HashMap<>();
    long rowOffset = 0;
    for (int index = 0; index < chunks.length; index++) {
      String url = CHUNK_URL_PREFIX + index;
      links.add(
          new TSparkArrowResultLink()
              .setFileLink(url)
              .setStartRowOffset(rowOffset)
              .setRowCount(chunks[index].rowCount())
              .setExpiryTime(Instant.now().plusSeconds(3600).toEpochMilli()));
      responses.put(
          url,
          ArrowResultChunkTest.response(
              index == 0 ? chunks[index].gatedAfterFirstBatch(gate) : chunks[index].full()));
      rowOffset += chunks[index].rowCount();
    }
    when(mockHttpClient.execute(isA(HttpUriRequest.class), eq(true)))
        .thenAnswer(
            invocation ->
                responses.get(invocation.<HttpUriRequest>getArgument(0).getURI().toString()));
    TTypeEntry intType = new TTypeEntry();
    intType.setPrimitiveEntry(new TPrimitiveTypeEntry().setType(TTypeId.INT_TYPE));
    TTableSchema schema =
        new TTableSchema()
            .setColumns(
                List.of(
                    new TColumnDesc()
                        .setColumnName("i")
                        .setPosition(0)
                        .setTypeDesc(new TTypeDesc().setTypes(List.of(intType)))));
    TFetchResultsResp resultsResp =
        new TFetchResultsResp()
            .setResults(new TRowSet().setResultLinks(links))
            .setResultSetMetadata(new TGetResultSetMetadataResp().setSchema(schema))
            .setHasMoreRows(false);
    ArrowResult result = new ArrowResult(resultsResp, parentStatement, session, mockHttpClient);
    assertEquals(
        streamingChunkProvider ? StreamingChunkProvider.class : RemoteChunkProvider.class,
        result.getChunkProvider().getClass());
    return result;
  }

  private static void assertNextRow(ArrowResult result, long row, int value) throws Exception {
    assertTrue(result.next());
    assertEquals(row, result.getCurrentRow());
    assertEquals(value, result.getObject(0));
  }

  /** An INT chunk with {@code numRows} rows split into batches of the given sizes. */
  private static AbstractArrowResultChunk intChunk(
      RootAllocator allocator, long numRows, int... batchSizes) throws Exception {
    ArrowResultChunk chunk =
        ArrowResultChunk.builder()
            .withStatementId(STATEMENT_ID)
            .withChunkInfo(
                new BaseChunkInfo().setChunkIndex(0L).setRowOffset(0L).setRowCount(numRows))
            .withChunkStatus(ChunkStatus.PROCESSING_SUCCEEDED)
            .build();
    List<List<ValueVector>> batches = new ArrayList<>();
    for (int b = 0; b < batchSizes.length; b++) {
      IntVector vector = new IntVector("i", allocator);
      vector.allocateNew(Math.max(1, batchSizes[b]));
      for (int r = 0; r < batchSizes[b]; r++) {
        vector.set(r, b * 1000 + r);
      }
      vector.setValueCount(batchSizes[b]);
      batches.add(List.of(vector));
    }
    chunk.recordBatchList = batches;
    chunk.arrowMetadata = Collections.singletonList(null);
    return chunk;
  }

  /** An INT result whose chunk provider serves {@code chunks} in order. */
  private ArrowResult resultOverChunks(List<AbstractArrowResultChunk> chunks) throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContextFactory.create(JDBC_URL, new Properties());
    when(session.getConnectionContext()).thenReturn(connectionContext);
    List<ColumnInfo> columns =
        List.of(
            new ColumnInfo()
                .setPosition(0L)
                .setName("i")
                .setTypeName(ColumnInfoTypeName.INT)
                .setTypeText("INT"));
    ResultManifest manifest =
        new ResultManifest()
            .setTotalChunkCount(0L)
            .setTotalRowCount(0L)
            .setSchema(new ResultSchema().setColumns(columns).setColumnCount(1L));
    ArrowResult result =
        new ArrowResult(manifest, new ResultData(), STATEMENT_ID, session, mockHttpClient);
    java.lang.reflect.Field provider = ArrowResult.class.getDeclaredField("chunkProvider");
    provider.setAccessible(true);
    provider.set(result, new ListChunkProvider(chunks));
    return result;
  }

  private static final class ListChunkProvider implements ChunkProvider {
    private final List<AbstractArrowResultChunk> chunks;
    private int index = -1;
    private boolean closed;

    ListChunkProvider(List<AbstractArrowResultChunk> chunks) {
      this.chunks = chunks;
    }

    @Override
    public boolean hasNextChunk() {
      return !closed && index < chunks.size() - 1;
    }

    @Override
    public boolean next() {
      if (!hasNextChunk()) {
        return false;
      }
      index++;
      return true;
    }

    @Override
    public AbstractArrowResultChunk getChunk() {
      return index < 0 ? null : chunks.get(index);
    }

    @Override
    public void close() {
      closed = true;
    }

    @Override
    public long getRowCount() {
      return chunks.stream().mapToLong(AbstractArrowResultChunk::getNumRows).sum();
    }

    @Override
    public long getChunkCount() {
      return chunks.size();
    }

    @Override
    public boolean isClosed() {
      return closed;
    }
  }
}
