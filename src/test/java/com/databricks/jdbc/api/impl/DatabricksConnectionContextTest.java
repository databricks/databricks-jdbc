package com.databricks.jdbc.api.impl;

import static com.databricks.jdbc.TestConstants.TEST_SCOPE_STRING;
import static com.databricks.jdbc.api.impl.DatabricksConnectionContext.buildPropertiesMap;
import static com.databricks.jdbc.api.impl.DatabricksConnectionContext.getLogLevel;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.GCP_GOOGLE_CREDENTIALS_AUTH_TYPE;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.GCP_GOOGLE_ID_AUTH_TYPE;
import static com.databricks.jdbc.common.DatabricksJdbcConstants.M2M_AUTH_TYPE;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.TestConstants;
import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.common.*;
import com.databricks.jdbc.common.safe.DatabricksDriverFeatureFlagsContextFactory;
import com.databricks.jdbc.exception.DatabricksDriverException;
import com.databricks.jdbc.exception.DatabricksParsingException;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.exception.DatabricksVendorCode;
import com.databricks.sdk.core.ProxyConfig;
import com.google.common.collect.ImmutableMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class DatabricksConnectionContextTest {

  private static final Properties properties = new Properties();
  private static final Properties properties_with_pwd = new Properties();
  private final List<IDatabricksConnectionContext> featureFlagContextsToCleanUp = new ArrayList<>();

  @BeforeAll
  public static void setUp() {
    properties.setProperty("password", "passwd");
    properties_with_pwd.setProperty("pwd", "passwd2");
  }

  @AfterEach
  public void cleanUpFeatureFlagContexts() {
    featureFlagContextsToCleanUp.forEach(
        DatabricksDriverFeatureFlagsContextFactory::removeInstance);
  }

  private void setFeatureFlagsContext(
      IDatabricksConnectionContext context, Map<String, String> flags) {
    featureFlagContextsToCleanUp.add(context);
    DatabricksDriverFeatureFlagsContextFactory.setFeatureFlagsContext(context, flags);
  }

  @Test
  public void testBuildPropertiesMap() {
    String connectionParamString = "param1=value1;param2=value2";
    Properties properties = new Properties();
    properties.setProperty("param3", "value3");

    ImmutableMap<String, String> propertiesMap =
        buildPropertiesMap(connectionParamString, properties);
    assertNotNull(propertiesMap);
    assertEquals(3, propertiesMap.size());
    assertEquals("value1", propertiesMap.get("param1"));
    assertEquals("value2", propertiesMap.get("param2"));
    assertEquals("value3", propertiesMap.get("param3"));
  }

  @ParameterizedTest
  @CsvSource({"url-value, url-value", "url-value, properties-value"})
  public void testBuildPropertiesMapUrlOverridesProperties(
      String urlValue, String propertiesValue) {
    Properties properties = new Properties();
    properties.setProperty("HTTPPATH", propertiesValue);

    ImmutableMap<String, String> propertiesMap =
        buildPropertiesMap("httpPath=" + urlValue, properties);

    assertEquals(1, propertiesMap.size());
    assertEquals(urlValue, propertiesMap.get("httppath"));
  }

  @Test
  public void testTelemetrySocketTimeoutDefault() throws DatabricksSQLException {
    DatabricksConnectionContext context =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    // Default is 5 seconds
    assertEquals(5, context.getTelemetrySocketTimeout());
  }

  @Test
  public void testTelemetrySocketTimeoutCustom() throws DatabricksSQLException {
    String url = TestConstants.VALID_URL_1 + ";TelemetrySocketTimeout=3";
    DatabricksConnectionContext context =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, properties);
    assertEquals(3, context.getTelemetrySocketTimeout());
  }

  @Test
  public void testParseInvalid() {
    assertThrows(
        DatabricksParsingException.class,
        () -> DatabricksConnectionContext.parse(TestConstants.INVALID_URL_1, properties));
    assertThrows(
        DatabricksParsingException.class,
        () -> DatabricksConnectionContext.parse(TestConstants.INVALID_URL_2, properties));
    assertThrows(
        DatabricksParsingException.class,
        () -> DatabricksConnectionContext.parse(null, properties));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "jdbc:databricks://localhost:8080",
        "jdbc:databricks://localhost:8080;httpPath=",
        "jdbc:databricks://localhost:8080;httpPath= "
      })
  public void testParseRejectsMissingRequiredConnectionParameters(String url) {
    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> DatabricksConnectionContext.parse(url, new Properties()));

    assertEquals("INPUT_VALIDATION_ERROR", exception.getSQLState());
    assertTrue(exception.getMessage().contains("httppath"));
  }

  @Test
  public void testRedactConnectionURL_masksSecretsKeepsRest() {
    String url =
        "jdbc:databricks://host.databricks.com:443/default;transportMode=https;ssl=1;"
            + "AuthMech=3;httpPath=/sql/1.0/warehouses/abc;UID=token;"
            + "PWD=dapiSECRET;OAuth2Secret=clientSecretVal;Auth_AccessToken=tokenVal";

    String redacted = DatabricksConnectionContext.redactConnectionURL(url);

    // Secrets masked.
    assertFalse(redacted.contains("dapiSECRET"));
    assertFalse(redacted.contains("clientSecretVal"));
    assertFalse(redacted.contains("tokenVal"));
    assertTrue(redacted.contains("PWD=****"));
    assertTrue(redacted.contains("OAuth2Secret=****"));
    assertTrue(redacted.contains("Auth_AccessToken=****"));
    // Non-secret params and host preserved.
    assertTrue(redacted.contains("jdbc:databricks://host.databricks.com:443/default"));
    assertTrue(redacted.contains("httpPath=/sql/1.0/warehouses/abc"));
    assertTrue(redacted.contains("UID=token"));
  }

  @Test
  public void testRedactConnectionURL_caseInsensitiveKeyAndNullSafe() {
    assertNull(DatabricksConnectionContext.redactConnectionURL(null));
    // Key match is case-insensitive (driver lowercases param keys when parsing).
    String redacted =
        DatabricksConnectionContext.redactConnectionURL(
            "jdbc:databricks://h:443/default;pwd=secret;ProxyPwd=proxySecret");
    assertFalse(redacted.contains("secret"));
    assertTrue(redacted.contains("pwd=****"));
    assertTrue(redacted.contains("ProxyPwd=****"));
  }

  @Test
  public void testParseValid() throws DatabricksSQLException {
    // test provided port
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertEquals("https://sample-host.18.azuredatabricks.net:9999", connectionContext.getHostUrl());
    assertEquals(TestConstants.VALID_URL_1, connectionContext.getConnectionURL());
    assertEquals("/sql/1.0/warehouses/999999999", connectionContext.getHttpPath());
    assertEquals("passwd", connectionContext.getToken());
    assertTrue(connectionContext.isOAuthDiscoveryModeEnabled());
    assertFalse(connectionContext.useJWTAssertion());
    assertEquals(connectionContext.getAuthFlow(), AuthFlow.BROWSER_BASED_AUTHENTICATION);
    assertEquals(7, connectionContext.parameters.size());
    assertEquals(CompressionCodec.LZ4_FRAME, connectionContext.getCompressionCodec());
    assertEquals(LogLevel.DEBUG, connectionContext.getLogLevel());
    assertNull(connectionContext.getClientSecret());
    assertEquals("./test1", connectionContext.getLogPathString());
    assertEquals(
        Arrays.asList(
            DatabricksJdbcConstants.SQL_SCOPE, DatabricksJdbcConstants.OFFLINE_ACCESS_SCOPE),
        connectionContext.getOAuthScopesForU2M());
    assertFalse(connectionContext.isAllPurposeCluster());
    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());

    // test default port
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_2, properties_with_pwd);
    assertEquals("https://sample-host.18.azuredatabricks.net:9999", connectionContext.getHostUrl());
    assertEquals("/sql/1.0/warehouses/9999999999", connectionContext.getHttpPath());
    assertEquals("passwd2", connectionContext.getToken());
    assertEquals("databricks-sql-jdbc", connectionContext.getClientId());
    assertEquals(7, connectionContext.parameters.size());
    assertEquals(CompressionCodec.LZ4_FRAME, connectionContext.getCompressionCodec());
    assertEquals(LogLevel.OFF, connectionContext.getLogLevel());
    assertEquals(System.getProperty("user.dir"), connectionContext.getLogPathString());
    assertEquals("3", connectionContext.parameters.get("authmech"));
    assertEquals(
        Arrays.asList(
            DatabricksJdbcConstants.SQL_SCOPE, DatabricksJdbcConstants.OFFLINE_ACCESS_SCOPE),
        connectionContext.getOAuthScopesForU2M());
    assertFalse(connectionContext.isAllPurposeCluster());
    assertEquals(DatabricksClientType.SEA, connectionContext.getClientType());

    // test aws port
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_3, properties);
    List<String> expected_scopes = List.of("sql", "offline_access");
    assertEquals("http://sample-host.cloud.databricks.com:9999", connectionContext.getHostUrl());
    assertEquals("/sql/1.0/warehouses/9999999999999999", connectionContext.getHttpPath());
    assertEquals("passwd", connectionContext.getToken());
    assertEquals("databricks-sql-jdbc", connectionContext.getClientId());
    assertEquals("sample-host.cloud.databricks.com", connectionContext.getHostForOAuth());
    assertEquals(AuthFlow.TOKEN_PASSTHROUGH, connectionContext.getAuthFlow());
    assertEquals(AuthMech.PAT, connectionContext.getAuthMech());
    assertEquals(CompressionCodec.NONE, connectionContext.getCompressionCodec());
    assertEquals(9, connectionContext.parameters.size());
    assertEquals(LogLevel.OFF, connectionContext.getLogLevel());
    assertEquals(
        connectionContext.getOAuthScopesForU2M(), Collections.singletonList(TEST_SCOPE_STRING));
    assertFalse(connectionContext.isAllPurposeCluster());
    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());

    // test gcp port
    Properties p1 = new Properties();
    p1.setProperty("GoogleServiceAccount", "abc-compute@developer.gserviceaccount.com");
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.GCP_TEST_URL, p1);
    assertEquals("https://sample-host.7.gcp.databricks.com:9999", connectionContext.getHostUrl());
    assertEquals("/sql/1.0/warehouses/9999999999999999", connectionContext.getHttpPath());
    assertEquals("databricks-sql-jdbc", connectionContext.getClientId());
    assertEquals("sample-host.7.gcp.databricks.com", connectionContext.getHostForOAuth());
    assertEquals(AuthMech.OAUTH, connectionContext.getAuthMech());
    assertEquals(AuthFlow.CLIENT_CREDENTIALS, connectionContext.getAuthFlow());
    assertEquals(connectionContext.getOAuthScopesForU2M(), expected_scopes);
    assertFalse(connectionContext.isAllPurposeCluster());
    assertEquals(5, connectionContext.parameters.size());
    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
    assertEquals(
        "abc-compute@developer.gserviceaccount.com", connectionContext.getGoogleServiceAccount());
    assertNull(connectionContext.getGoogleCredentials());
    assertEquals(GCP_GOOGLE_ID_AUTH_TYPE, connectionContext.getGcpAuthType());

    // test gcp port with google credentials file
    Properties p2 = new Properties();
    p2.setProperty("GoogleCredentialsFile", "/path/to/credentials.json");
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.GCP_TEST_URL, p2);
    assertEquals(GCP_GOOGLE_CREDENTIALS_AUTH_TYPE, connectionContext.getGcpAuthType());

    // test gcp with Client Secret
    Properties p3 = new Properties();
    p3.setProperty("OAuth2Secret", "client_secret");
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.GCP_TEST_URL, p3);
    assertEquals(M2M_AUTH_TYPE, connectionContext.getGcpAuthType());
  }

  @Test
  public void testU2MOAuthScopesUseSpaceSeparatedAuthScope() throws DatabricksSQLException {
    String jdbcUrl =
        "jdbc:databricks://sample-host.cloud.databricks.com:443/default;SSL=1;AuthMech=11;"
            + "Auth_Flow=2;httpPath=/sql/1.0/warehouses/99999999;Auth_Scope= sql   jobs ";
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(jdbcUrl, new Properties());

    assertEquals(List.of("sql", "jobs"), context.getOAuthScopesForU2M());
  }

  @Test
  public void testU2MBlankAuthScopeUsesDefault() throws DatabricksSQLException {
    String jdbcUrl =
        "jdbc:databricks://sample-host.cloud.databricks.com:443/default;SSL=1;AuthMech=11;"
            + "Auth_Flow=2;httpPath=/sql/1.0/warehouses/99999999;Auth_Scope=   ";
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(jdbcUrl, new Properties());

    assertEquals(List.of("sql", "offline_access"), context.getOAuthScopesForU2M());
  }

  @Test
  public void testEmptySchemaConvertedToNull() throws DatabricksSQLException {
    String urlWithEmptySchema =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/;ssl=1;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/999999999;LogLevel=debug;LogPath=./test1;auth_flow=2";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithEmptySchema, properties);
    assertNull(connectionContext.getSchema());
  }

  @Test
  public void testParseValidBasicUrl() throws DatabricksSQLException {
    // test default AuthMech
    Properties props = new Properties();
    String httpPath = "/sql/1.0/warehouses/fgff575757";
    props.put("password", "passwd");
    props.put("httpPath", httpPath);
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_BASE_URL_1, props);
    assertEquals(AuthMech.PAT, connectionContext.getAuthMech());
    assertEquals("passwd", connectionContext.getToken());
    assertEquals(httpPath, connectionContext.getHttpPath());
    assertEquals(2, connectionContext.parameters.size());

    // test url without <;>
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_BASE_URL_3, props);
    assertEquals(AuthMech.PAT, connectionContext.getAuthMech());
    assertEquals("passwd", connectionContext.getToken());
    assertEquals(httpPath, connectionContext.getHttpPath());
    assertEquals(2, connectionContext.parameters.size());
  }

  @Test
  public void testParseWithDefaultStringColumnLength() throws DatabricksSQLException {
    // Test case 1: Valid DefaultStringColumnLength
    String validJdbcUrl = TestConstants.VALID_URL_1;
    Properties properties = new Properties();
    properties.put("DefaultStringColumnLength", 500);
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(validJdbcUrl, properties);
    assertEquals(500, connectionContext.getDefaultStringColumnLength());

    // Test case 2: Out of bounds DefaultStringColumnLength
    properties.put("DefaultStringColumnLength", 400000);
    connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(validJdbcUrl, properties);
    assertEquals(255, connectionContext.getDefaultStringColumnLength());

    // Test case 3: Negative DefaultStringColumnLength
    properties.put("DefaultStringColumnLength", -1);
    connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(validJdbcUrl, properties);
    assertEquals(255, connectionContext.getDefaultStringColumnLength());

    // Test case 4: Invalid format DefaultStringColumnLength
    properties.put("DefaultStringColumnLength", "invalid");
    connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(validJdbcUrl, properties);
    assertEquals(255, connectionContext.getDefaultStringColumnLength());
  }

  @Test
  public void testPortStringAndAuthEndpointsThroughConnectionParameters()
      throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_8, properties);
    assertEquals(123, connectionContext.port);
    assertEquals("tokenEndpoint", connectionContext.getTokenEndpoint());
    assertEquals("authEndpoint", connectionContext.getAuthEndpoint());
    assertEquals("test_kid", connectionContext.getKID());
    assertEquals("test_algo", connectionContext.getJWTAlgorithm());
    assertEquals("test_phrase", connectionContext.getJWTPassphrase());
    assertEquals("test_key_file", connectionContext.getJWTKeyFile());
    assertTrue(connectionContext.useJWTAssertion());
    assertThrows(
        DatabricksSQLException.class,
        () -> DatabricksConnectionContext.parse(TestConstants.INVALID_URL_3, properties));
  }

  @Test
  public void testCompressionTypeParsing() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_4, properties);
    assertEquals(CompressionCodec.LZ4_FRAME, connectionContext.getCompressionCodec());
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(
                TestConstants.VALID_URL_WITH_INVALID_COMPRESSION_TYPE, properties);
    assertEquals(CompressionCodec.LZ4_FRAME, connectionContext.getCompressionCodec());
  }

  @Test
  public void AuthFlowParsing() {
    assertEquals(AuthMech.PAT, AuthMech.parseAuthMech("3"), "Parsing '3' should return PAT");
    assertEquals(AuthMech.OAUTH, AuthMech.parseAuthMech("11"), "Parsing '11' should return OAUTH");
    assertThrows(
        DatabricksDriverException.class,
        () -> AuthMech.parseAuthMech("1"),
        "Parsing unsupported value should throw exception");
    assertThrows(
        DatabricksDriverException.class,
        () -> AuthMech.parseAuthMech("non-numeric"),
        "Parsing non-numeric value should throw NumberFormatException");
  }

  @Test
  public void parse_rejectsUnsupportedAuthMech_withInputValidationError() {
    // An unsupported AuthMech must fail fast at connect time with a clean INPUT_VALIDATION_ERROR,
    // instead of crashing deep inside client-configurator setup with a "Recursive update" /
    // StackOverflowError.
    String url =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999;ssl=1;AuthMech=99;"
            + "httpPath=/sql/1.0/warehouses/999999999";
    DatabricksSQLException ex =
        assertThrows(
            DatabricksSQLException.class, () -> DatabricksConnectionContext.parse(url, properties));
    assertEquals("INPUT_VALIDATION_ERROR", ex.getSQLState());
  }

  @Test
  public void testFetchSchemaType() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_5, properties);
    assertNull(connectionContext.getSchema());

    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_6, properties);
    assertEquals("schemaName", connectionContext.getSchema());
  }

  @Test
  public void testEndpointHttpPathParsing() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_7, properties);
    assertEquals("/sql/1.0/endpoints/999999999", connectionContext.getHttpPath());
  }

  @Test
  public void testEndpointURL() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_CLUSTER_URL, properties);
    assertEquals(
        "https://sample-host.cloud.databricks.com:9999/sql/protocolv1/o/9999999999999999/9999999999999999999",
        connectionContext.getEndpointURL());
  }

  @Test
  public void testFetchCatalog() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_5, properties);
    assertNull(connectionContext.getCatalog());

    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_6, properties);
    assertEquals("catalogName", connectionContext.getCatalog());
  }

  @Test
  public void testEnableCloudFetch() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_5, properties);
    assertTrue(connectionContext.shouldEnableArrow());
    // EnableArrow=0 is deprecated and ignored on non-AIX platforms — always returns true
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_7, properties);
    assertTrue(connectionContext.shouldEnableArrow());
  }

  @Test
  public void testShouldEnableArrow_defaultIsTrue() throws DatabricksSQLException {
    // On non-AIX, Arrow is always enabled regardless of EnableArrow setting
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertTrue(ctx.shouldEnableArrow(), "Arrow should be enabled by default");
  }

  @Test
  public void testShouldEnableArrow_explicitDisableIgnoredOnNonAix() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1 + ";EnableArrow=0", properties);
    assertTrue(ctx.shouldEnableArrow(), "EnableArrow=0 should be ignored on non-AIX");
  }

  @Test
  public void testAllPurposeClusterParsing() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_CLUSTER_URL, properties);
    assertEquals("https://sample-host.cloud.databricks.com:9999", connectionContext.getHostUrl());
    assertEquals(
        "sql/protocolv1/o/9999999999999999/9999999999999999999", connectionContext.getHttpPath());
    assertEquals("passwd", connectionContext.getToken());
    assertEquals(CompressionCodec.LZ4_FRAME, connectionContext.getCompressionCodec());
    assertEquals(5, connectionContext.parameters.size());
    assertEquals(LogLevel.WARN, connectionContext.getLogLevel());
    assertTrue(connectionContext.isAllPurposeCluster());
    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  @ParameterizedTest
  @CsvSource({"1, true, THRIFT", "1, false, THRIFT", "0, true, SEA", "0, false, THRIFT"})
  public void testAllPurposeClusterExplicitClientSelectionAndFeatureFlag(
      String useThriftClient, boolean apcSeaEnabled, DatabricksClientType expected)
      throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(
                TestConstants.VALID_CLUSTER_URL + ";UseThriftClient=" + useThriftClient,
                properties);
    setFeatureFlagsContext(
        connectionContext,
        Collections.singletonMap(
            "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbcApc",
            String.valueOf(apcSeaEnabled)));

    assertEquals(expected, connectionContext.getClientType());
  }

  @ParameterizedTest
  @CsvSource({"true, SEA", "false, THRIFT"})
  public void testAllPurposeClusterUsesDedicatedFeatureFlag(
      boolean apcSeaEnabled, DatabricksClientType expected) throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_CLUSTER_URL, properties);
    setFeatureFlagsContext(
        connectionContext,
        Collections.singletonMap(
            "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbcApc",
            String.valueOf(apcSeaEnabled)));

    assertEquals(expected, connectionContext.getClientType());
  }

  @Test
  public void testAllPurposeClusterDefaultsToThriftWhenDedicatedFeatureFlagIsMissing()
      throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(
                TestConstants.VALID_CLUSTER_URL + ";UseBoundedSeaApi=1", properties);
    setFeatureFlagsContext(
        connectionContext,
        Collections.singletonMap(
            "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "true"));

    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  @Test
  public void testAllPurposeClusterCatalogPatternForcesThriftBeforeDedicatedFeatureFlag()
      throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(
                TestConstants.VALID_CLUSTER_URL + ";TreatMetadataCatalogNameAsPattern=1",
                properties);
    setFeatureFlagsContext(
        connectionContext,
        Collections.singletonMap(
            "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbcApc",
            "true"));

    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  @Test
  public void testAllPurposeClusterExplicitSeaOverridesCatalogPattern()
      throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(
                TestConstants.VALID_CLUSTER_URL
                    + ";UseThriftClient=0;TreatMetadataCatalogNameAsPattern=1",
                properties);
    setFeatureFlagsContext(
        connectionContext,
        Collections.singletonMap(
            "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbcApc",
            "true"));

    assertEquals(DatabricksClientType.SEA, connectionContext.getClientType());
  }

  @Test
  public void testLegacyCliServicePathAlwaysUsesThrift() throws DatabricksSQLException {
    String legacyCliServiceUrl =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;ssl=1;"
            + "httpPath=cliservice;AuthMech=3;UseThriftClient=0";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(legacyCliServiceUrl, properties);
    setFeatureFlagsContext(
        connectionContext,
        Collections.singletonMap(
            "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbcApc",
            "true"));

    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  @Test
  public void testAllPurposeClusterClientTypeIsConnectionScoped() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_CLUSTER_URL, properties);
    setFeatureFlagsContext(
        connectionContext,
        Collections.singletonMap(
            "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbcApc",
            "true"));
    assertEquals(DatabricksClientType.SEA, connectionContext.getClientType());

    setFeatureFlagsContext(
        connectionContext,
        Collections.singletonMap(
            "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbcApc",
            "false"));
    assertEquals(DatabricksClientType.SEA, connectionContext.getClientType());
  }

  @ParameterizedTest
  @CsvSource({"';UseThriftClient=0', false", "'', true"})
  public void testAllPurposeClusterRequiresArrowBeforeExplicitSeaOrDedicatedFeatureFlag(
      String urlSuffix, boolean apcSeaEnabled) throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        spy(
            (DatabricksConnectionContext)
                DatabricksConnectionContext.parse(
                    TestConstants.VALID_CLUSTER_URL + urlSuffix, properties));
    doReturn(false).when(connectionContext).shouldEnableArrow();
    setFeatureFlagsContext(
        connectionContext,
        Collections.singletonMap(
            "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbcApc",
            String.valueOf(apcSeaEnabled)));

    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientTypeFromContext());
  }

  @Test
  public void testRowsFetchedPerBlockDefault() throws DatabricksSQLException {
    // Test with default value
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_CLUSTER_URL, properties);
    assertEquals(100000, connectionContext.getRowsFetchedPerBlock());
  }

  @ParameterizedTest
  @MethodSource("rowsFetchedPerBlockTestCases")
  public void testRowsFetchedPerBlock(String value, Integer expectedResult)
      throws DatabricksSQLException {
    Properties testProperties = new Properties();
    testProperties.setProperty("password", "passwd");
    testProperties.setProperty("RowsFetchedPerBlock", value);

    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_CLUSTER_URL, testProperties);
    assertEquals(expectedResult, connectionContext.getRowsFetchedPerBlock());
  }

  private static Stream<Arguments> rowsFetchedPerBlockTestCases() {
    return Stream.of(
        Arguments.of("500000", 500000), // Valid positive value
        Arguments.of("1", 1), // Valid minimum positive value
        Arguments.of("0", 2000000), // Zero returns default
        Arguments.of("-100", 2000000)); // Negative returns default
  }

  @Test
  public void testParsingOfUrlWithoutDefault() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_5, properties);
    assertEquals("/sql/1.0/warehouses/9999999999999999", connectionContext.getHttpPath());
    assertEquals("passwd", connectionContext.getToken());
    assertEquals(CompressionCodec.LZ4_FRAME, connectionContext.getCompressionCodec());
    assertEquals(6, connectionContext.parameters.size());
    assertEquals("http://sample-host.cloud.databricks.com:9999", connectionContext.getHostUrl());
    assertEquals(LogLevel.OFF, connectionContext.getLogLevel());
  }

  @Test
  public void testPollingInterval() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_5, properties);
    assertEquals(200, connectionContext.getAsyncExecPollInterval());

    DatabricksConnectionContext connectionContextWithPoll =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_POLLING, properties);
    assertEquals(500, connectionContextWithPoll.getAsyncExecPollInterval());
  }

  @Test
  public void testParsingOfUrlWithEnableDirectResultsFlag() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_5, properties);
    assertEquals(false, connectionContext.getDirectResultMode());
    DatabricksConnectionContext connectionContext2 =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_4, properties);
    assertEquals(true, connectionContext2.getDirectResultMode());
  }

  @Test
  public void testWithNoEnableDirectResultsFlag() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_3, properties);
    assertEquals(true, connectionContext.getDirectResultMode());
  }

  @Test
  public void testParsingOfCustomHeaders() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(
                TestConstants.VALID_URL_WITH_CUSTOM_HEADERS, properties);
    assertEquals("headerValue1", connectionContext.getCustomHeaders().get("HEADER_KEY_1"));
    assertEquals("headerValue2", connectionContext.getCustomHeaders().get("headerKey2"));
  }

  @Test
  public void testGetVolumeOperationPathsFlag() throws Exception {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_WITH_VOLUME_ALLOWED_PATH, properties);
    assertEquals("/tmp2", connectionContext.getVolumeOperationAllowedPaths());
    assertEquals(List.of(429, 503, 504), connectionContext.getUCIngestionRetriableHttpCodes());
    assertEquals(600, connectionContext.getUCIngestionRetryTimeoutSeconds());

    connectionContext =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_WITH_STAGING_ALLOWED_PATH, properties);
    assertEquals("/tmp", connectionContext.getVolumeOperationAllowedPaths());
    assertEquals(List.of(503, 504), connectionContext.getUCIngestionRetriableHttpCodes());
    assertEquals(720, connectionContext.getUCIngestionRetryTimeoutSeconds());

    connectionContext = DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertEquals("", connectionContext.getVolumeOperationAllowedPaths());
    assertEquals(
        List.of(408, 429, 500, 502, 503, 504),
        connectionContext.getUCIngestionRetriableHttpCodes());
    assertEquals(900, connectionContext.getUCIngestionRetryTimeoutSeconds());
  }

  @Test
  public void testParsingOfUrlWithProxy() throws DatabricksSQLException {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_WITH_PROXY, properties);
    assertTrue(connectionContext.getUseProxy());
    assertEquals("127.0.0.1", connectionContext.getProxyHost());
    assertEquals(8080, connectionContext.getProxyPort());
    assertEquals(ProxyConfig.ProxyAuthType.BASIC, connectionContext.getProxyAuthType());
    assertEquals("proxyUser", connectionContext.getProxyUser());
    assertEquals("proxyPassword", connectionContext.getProxyPassword());

    System.setProperty("https.proxyHost", "localhost");
    System.setProperty("https.proxyPort", "8080");
    IDatabricksConnectionContext connectionContextWithCFProxy =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_WITH_PROXY_AND_CF_PROXY, properties);
    assertTrue(connectionContextWithCFProxy.getUseSystemProxy());
    assertTrue(connectionContextWithCFProxy.getUseProxy());
    assertEquals("127.0.1.2", connectionContextWithCFProxy.getCloudFetchProxyHost());
    assertEquals(8081, connectionContextWithCFProxy.getCloudFetchProxyPort());
    assertEquals(
        ProxyConfig.ProxyAuthType.SPNEGO,
        connectionContextWithCFProxy.getCloudFetchProxyAuthType());
    assertEquals("cfProxyUser", connectionContextWithCFProxy.getCloudFetchProxyUser());
    assertEquals("cfProxyPassword", connectionContextWithCFProxy.getCloudFetchProxyPassword());
  }

  @Test
  public void testParsingOfUrlWithSpecifiedCatalogAndSchema() throws DatabricksSQLException {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_WITH_CONN_CATALOG_CONN_SCHEMA_PROVIDED, properties);
    assertEquals("sampleCatalog", connectionContext.getCatalog());
    assertEquals("sampleSchema", connectionContext.getSchema());
    IDatabricksConnectionContext connectionContext2 =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_WITH_CONN_CATALOG_CONN_SCHEMA_NOT_PROVIDED, properties);
    assertEquals("default", connectionContext2.getSchema());
    assertEquals(null, connectionContext2.getCatalog());
    IDatabricksConnectionContext connectionContext3 =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_WITH_CONN_CATALOG_CONN_SCHEMA_NOT_PROVIDED_WITHOUT_SCHEMA,
            properties);
    assertEquals(null, connectionContext3.getSchema());
    assertEquals(null, connectionContext3.getCatalog());
  }

  @Test
  void testLogLevels() {
    assertEquals(getLogLevel(123), LogLevel.OFF);
    assertEquals(getLogLevel(0), LogLevel.OFF);
    assertEquals(getLogLevel(1), LogLevel.FATAL);
    assertEquals(getLogLevel(2), LogLevel.ERROR);
    assertEquals(getLogLevel(3), LogLevel.WARN);
    assertEquals(getLogLevel(4), LogLevel.INFO);
    assertEquals(getLogLevel(5), LogLevel.DEBUG);
    assertEquals(getLogLevel(6), LogLevel.TRACE);
  }

  @ParameterizedTest
  @CsvSource(
      value = {
        "<NULL>, DEBUG",
        "'', DEBUG",
        "6, TRACE",
        "0, OFF",
        "'  trace  ', TRACE",
        "nope, DEBUG"
      },
      nullValues = "<NULL>")
  void testTelemetryLogLevelParameterized(String input, TelemetryLogLevel expected)
      throws DatabricksSQLException {
    String baseUrl = TestConstants.VALID_URL_1;
    Properties props = new Properties();
    if (input != null) {
      props.setProperty("telemetryLogLevel", input);
    }
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(baseUrl, props);
    assertEquals(expected, ctx.getTelemetryLogLevel());
  }

  @Test
  public void testGetOAuth2RedirectUrlPorts() throws DatabricksSQLException {
    // Test default value
    Properties props = new Properties();
    DatabricksConnectionContext context =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    List<Integer> ports = context.getOAuth2RedirectUrlPorts();
    assertEquals(1, ports.size());
    assertEquals(8020, ports.get(0)); // Default value

    // Test single port
    props = new Properties();
    props.setProperty("OAuth2RedirectUrlPort", "9090");
    context =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    ports = context.getOAuth2RedirectUrlPorts();
    assertEquals(1, ports.size());
    assertEquals(9090, ports.get(0));

    // Test multiple ports
    props = new Properties();
    props.setProperty("OAuth2RedirectUrlPort", "9090,9091,9092");
    context =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    ports = context.getOAuth2RedirectUrlPorts();
    assertEquals(3, ports.size());
    assertEquals(9090, ports.get(0));
    assertEquals(9091, ports.get(1));
    assertEquals(9092, ports.get(2));

    // Test invalid format
    props = new Properties();
    props.setProperty("OAuth2RedirectUrlPort", "invalid");
    context =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    assertThrows(DatabricksDriverException.class, context::getOAuth2RedirectUrlPorts);
  }

  @Test
  public void testTokenCacheSettings() throws DatabricksSQLException {
    // Test with token cache disabled (default)
    String jdbcUrl =
        "jdbc:databricks://adb-565757575.18.azuredatabricks.net:4423/default;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/erg6767gg;EnableTokenCache=0";
    Properties properties = new Properties();
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(jdbcUrl, properties);
    assertFalse(connectionContext.isTokenCacheEnabled());
    assertNull(connectionContext.getTokenCachePassPhrase());

    // Test with token cache enabled but no passphrase
    jdbcUrl =
        "jdbc:databricks://adb-565757575.18.azuredatabricks.net:4423/default;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/erg6767gg;EnableTokenCache=1";
    connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(jdbcUrl, properties);
    assertTrue(connectionContext.isTokenCacheEnabled());
    assertNull(connectionContext.getTokenCachePassPhrase());

    // Test with token cache enabled and passphrase specified
    jdbcUrl =
        "jdbc:databricks://adb-565757575.18.azuredatabricks.net:4423/default;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/erg6767gg;EnableTokenCache=1;TokenCachePassPhrase=testpass";
    connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(jdbcUrl, properties);
    assertTrue(connectionContext.isTokenCacheEnabled());
    assertEquals("testpass", connectionContext.getTokenCachePassPhrase());

    // Test with token cache enabled via properties
    jdbcUrl =
        "jdbc:databricks://adb-565757575.18.azuredatabricks.net:4423/default;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/erg6767gg";
    properties.setProperty("EnableTokenCache", "1");
    properties.setProperty("TokenCachePassPhrase", "proppass");
    connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(jdbcUrl, properties);
    assertTrue(connectionContext.isTokenCacheEnabled());
    assertEquals("proppass", connectionContext.getTokenCachePassPhrase());
  }

  @Test
  public void testSSLKeystoreParameters() throws DatabricksSQLException {
    // Test case 1: Default settings (all null)
    String validJdbcUrl = TestConstants.VALID_URL_1;
    Properties properties = new Properties();
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(validJdbcUrl, properties);
    assertNull(connectionContext.getSSLKeyStore());
    assertNull(connectionContext.getSSLKeyStorePassword());
    assertEquals("JKS", connectionContext.getSSLKeyStoreType());
    assertNull(connectionContext.getSSLKeyStoreProvider());

    // Test case 2: With keystore parameters
    properties.put("SSLKeyStore", "/path/to/keystore.jks");
    properties.put("SSLKeyStorePwd", "keystorepassword");
    properties.put("SSLKeyStoreType", "PKCS12");
    properties.put("SSLKeyStoreProvider", "SunJSSE");
    connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(validJdbcUrl, properties);
    assertEquals("/path/to/keystore.jks", connectionContext.getSSLKeyStore());
    assertEquals("keystorepassword", connectionContext.getSSLKeyStorePassword());
    assertEquals("PKCS12", connectionContext.getSSLKeyStoreType());
    assertEquals("SunJSSE", connectionContext.getSSLKeyStoreProvider());
  }

  @Test
  public void testSSLTrustStoreParameters() throws DatabricksSQLException {
    // Test case 1: Default settings (all null)
    String validJdbcUrl = TestConstants.VALID_URL_1;
    Properties properties = new Properties();
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(validJdbcUrl, properties);
    assertNull(connectionContext.getSSLTrustStore());

    // Test case 2: With truststore parameters
    properties.put("SSLTrustStore", "/path/to/truststore.jks");
    properties.put("SSLTrustStorePwd", "truststorepassword");
    properties.put("SSLTrustStoreType", "PKCS12");
    properties.put("SSLTrustStoreProvider", "SunJSSE");
    connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(validJdbcUrl, properties);
  }

  @Test
  public void testUidValidation_ValidToken() throws DatabricksSQLException {
    // Test that UID=token is valid
    String urlWithValidUid =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/999999999;UID=token";
    Properties properties = new Properties();
    properties.setProperty("password", "passwd");

    // Should not throw exception
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithValidUid, properties);
    assertNotNull(connectionContext);
  }

  @Test
  public void testUidValidation_NoUidProvided() throws DatabricksSQLException {
    // Test that missing UID is valid (backward compatibility)
    String urlWithoutUid =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/999999999";
    Properties properties = new Properties();
    properties.setProperty("password", "passwd");

    // Should not throw exception
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(urlWithoutUid, properties);
    assertNotNull(connectionContext);
  }

  @Test
  public void testUidValidation_EmptyUid() {
    // Test that UID= (empty) is invalid
    String urlWithEmptyUid =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/999999999;UID=";
    Properties properties = new Properties();
    properties.setProperty("password", "passwd");

    // Should throw DatabricksValidationException with vendor code 500174
    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> DatabricksConnectionContext.parse(urlWithEmptyUid, properties));
    assertTrue(exception.getMessage().contains("Invalid UID parameter"));
    assertEquals(DatabricksVendorCode.INCORRECT_UID.getCode(), exception.getErrorCode());
  }

  @Test
  public void testUidValidation_InvalidUidValue() {
    // Test that UID=user is invalid
    String urlWithInvalidUid =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/999999999;UID=user";
    Properties properties = new Properties();
    properties.setProperty("password", "passwd");

    // Should throw DatabricksValidationException with vendor code 500174
    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> DatabricksConnectionContext.parse(urlWithInvalidUid, properties));
    assertTrue(exception.getMessage().contains("Invalid UID parameter"));
    assertEquals(DatabricksVendorCode.INCORRECT_UID.getCode(), exception.getErrorCode());
  }

  @Test
  public void testUidValidation_InvalidUidInProperties() {
    // Test UID validation when provided via Properties instead of URL
    String baseUrl =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/999999999";
    Properties properties = new Properties();
    properties.setProperty("password", "passwd");
    properties.setProperty("UID", "admin"); // Invalid UID value

    // Should throw DatabricksValidationException
    DatabricksSQLException exception =
        assertThrows(
            DatabricksSQLException.class,
            () -> DatabricksConnectionContext.parse(baseUrl, properties));
    assertEquals(DatabricksVendorCode.INCORRECT_UID.getCode(), exception.getErrorCode());
    assertTrue(exception.getMessage().contains("Expected 'token' or omit UID parameter entirely"));
  }

  @Test
  public void testUidValidation_ValidUidInProperties() throws DatabricksSQLException {
    // Test that UID=token in Properties is valid
    String baseUrl =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/999999999";
    Properties properties = new Properties();
    properties.setProperty("password", "passwd");
    properties.setProperty("UID", "token"); // Valid UID value

    // Should not throw exception
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(baseUrl, properties);
    assertNotNull(connectionContext);
  }

  @Test
  public void testSqlExecDirectResultsEnabled() throws DatabricksSQLException {
    // Test default value (should be true)
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertTrue(connectionContext.getDirectResultMode());

    // Test when EnableSQLExecDirectResults=1
    String urlWithDirectResults =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;EnableSQLExecDirectResults=1";
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithDirectResults, properties);
    assertTrue(connectionContext.getDirectResultMode());

    // Test when EnableSQLExecDirectResults=0
    String urlWithoutDirectResults =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;EnableSQLExecDirectResults=0";
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithoutDirectResults, properties);
    assertFalse(connectionContext.getDirectResultMode());
  }

  @Test
  public void testEnableMultipleCatalogSupport() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertTrue(connectionContext.getEnableMultipleCatalogSupport());

    String urlWithMultipleCatalogEnabled =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;enableMultipleCatalogSupport=1";
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithMultipleCatalogEnabled, properties);
    assertTrue(connectionContext.getEnableMultipleCatalogSupport());

    String urlWithMultipleCatalogDisabled =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;enableMultipleCatalogSupport=0";
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithMultipleCatalogDisabled, properties);
    assertFalse(connectionContext.getEnableMultipleCatalogSupport());

    Properties propsWithParam = new Properties();
    propsWithParam.setProperty("password", "passwd");
    propsWithParam.setProperty("enableMultipleCatalogSupport", "0");
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, propsWithParam);
    assertFalse(connectionContext.getEnableMultipleCatalogSupport());

    Properties propsWithInvalidParam = new Properties();
    propsWithInvalidParam.setProperty("password", "passwd");
    propsWithInvalidParam.setProperty("enableMultipleCatalogSupport", "invalid");
    connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, propsWithInvalidParam);
    assertFalse(connectionContext.getEnableMultipleCatalogSupport());
  }

  // ===== Lazy Initialization Tests =====

  @Test
  public void testClientTypeIsCachedAfterFirstAccess() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_2, properties_with_pwd);

    // First call should compute the client type
    DatabricksClientType firstCall = connectionContext.getClientType();
    // Second call should return cached value
    DatabricksClientType secondCall = connectionContext.getClientType();

    assertEquals(firstCall, secondCall);
    assertEquals(DatabricksClientType.SEA, firstCall);
  }

  @Test
  public void testClientTypeThreadSafety() throws Exception {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_2, properties_with_pwd);

    int numThreads = 10;
    Thread[] threads = new Thread[numThreads];
    DatabricksClientType[] results = new DatabricksClientType[numThreads];

    for (int i = 0; i < numThreads; i++) {
      final int index = i;
      threads[i] = new Thread(() -> results[index] = connectionContext.getClientType());
    }

    // Start all threads at once
    for (Thread thread : threads) {
      thread.start();
    }

    // Wait for all threads to complete
    for (Thread thread : threads) {
      thread.join();
    }

    // All threads should get the same result
    DatabricksClientType expected = results[0];
    for (DatabricksClientType result : results) {
      assertEquals(expected, result);
    }
  }

  // ===== Client Type Selection Logic Tests =====

  @Test
  public void testClientTypeWithExplicitUseThriftClientEnabled() throws DatabricksSQLException {
    String urlWithThrift =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;UseThriftClient=1;EnableArrow=1;EnableQueryResultDownload=1";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(urlWithThrift, properties);
    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  @Test
  public void testClientTypeWithExplicitUseThriftClientDisabled() throws DatabricksSQLException {
    String urlWithSea =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;UseThriftClient=0";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(urlWithSea, properties);
    assertEquals(DatabricksClientType.SEA, connectionContext.getClientType());
  }

  @Test
  public void testClientTypeWhenArrowDisabled_nonAix_ignoredDefaultsToThrift()
      throws DatabricksSQLException {
    // EnableArrow=0 is ignored on non-AIX — but without SEA feature flag, defaults to THRIFT
    String urlWithArrowDisabled =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;EnableArrow=0";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithArrowDisabled, properties);
    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  @ParameterizedTest(name = "arrow={0}, cloudFetch={1}, boundedSea={2}, serverSea={3}")
  @CsvSource({
    "true,  true,  true,  true,  SEA",
    "true,  true,  false, false, THRIFT",
    "true,  false, true,  true,  SEA",
    "true,  false, true,  false, THRIFT",
    "true,  false, false, true,  THRIFT",
    "false, false, true,  true,  THRIFT"
  })
  public void testAutomaticClientSelectionGrid(
      boolean arrowEnabled,
      boolean cloudFetchEnabled,
      boolean boundedSeaEnabled,
      boolean serverSeaEnabled,
      DatabricksClientType expectedClientType)
      throws DatabricksSQLException {
    String url =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;EnableQueryResultDownload="
            + (cloudFetchEnabled ? "1" : "0")
            + ";UseBoundedSeaApi="
            + (boundedSeaEnabled ? "1" : "0");
    DatabricksConnectionContext connectionContext =
        spy((DatabricksConnectionContext) DatabricksConnectionContext.parse(url, properties));
    doReturn(arrowEnabled).when(connectionContext).shouldEnableArrow();
    Map<String, String> flags = new HashMap<>();
    flags.put(
        "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc",
        String.valueOf(serverSeaEnabled));
    setFeatureFlagsContext(connectionContext, flags);

    assertEquals(expectedClientType, connectionContext.getClientTypeFromContext());
  }

  @Test
  public void testClientTypeWhenBothArrowAndCloudFetchDisabledAndFeatureFlagDisabled_nonAix()
      throws DatabricksSQLException {
    String urlWithBothDisabled =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;EnableArrow=0;EnableQueryResultDownload=0";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithBothDisabled, properties);
    Map<String, String> flags = new HashMap<>();
    flags.put("databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "false");
    DatabricksDriverFeatureFlagsContextFactory.setFeatureFlagsContext(connectionContext, flags);

    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  // ===== setClientType Override Tests =====

  @Test
  public void testSetClientTypeBeforeFirstAccess() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_3, properties);

    // Set client type before accessing
    connectionContext.setClientType(DatabricksClientType.SEA);

    // Should return the overridden value
    assertEquals(DatabricksClientType.SEA, connectionContext.getClientType());
  }

  @Test
  public void testSetClientTypeAfterFirstAccess() throws DatabricksSQLException {
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_3, properties);

    // First access computes THRIFT
    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());

    // Override to SEA
    connectionContext.setClientType(DatabricksClientType.SEA);

    // Should return the new overridden value
    assertEquals(DatabricksClientType.SEA, connectionContext.getClientType());
  }

  // ===== Feature Flag Value Tests =====

  @Test
  public void testClientTypeWithFeatureFlagEnabled() throws DatabricksSQLException {
    String url =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;EnableArrow=1;EnableQueryResultDownload=1";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, properties);

    // Mock feature flag to return true
    Map<String, String> flags = new HashMap<>();
    flags.put("databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "true");
    DatabricksDriverFeatureFlagsContextFactory.setFeatureFlagsContext(connectionContext, flags);

    assertEquals(DatabricksClientType.SEA, connectionContext.getClientType());
  }

  @Test
  public void testClientTypeWithFeatureFlagDisabled() throws DatabricksSQLException {
    String url =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;EnableArrow=1;EnableQueryResultDownload=1";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, properties);

    // Mock feature flag to return false
    Map<String, String> flags = new HashMap<>();
    flags.put("databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "false");
    DatabricksDriverFeatureFlagsContextFactory.setFeatureFlagsContext(connectionContext, flags);

    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  @Test
  public void testClientTypeWithInvalidFeatureFlagValue() throws DatabricksSQLException {
    String url =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;EnableArrow=1;EnableQueryResultDownload=1";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, properties);

    // Mock feature flag to return invalid value
    Map<String, String> flags = new HashMap<>();
    flags.put(
        "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "invalid");
    DatabricksDriverFeatureFlagsContextFactory.setFeatureFlagsContext(connectionContext, flags);

    // Should default to THRIFT
    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  @Test
  public void testClientTypeWithEmptyFeatureFlagValue() throws DatabricksSQLException {
    String url =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;EnableArrow=1;EnableQueryResultDownload=1";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, properties);

    // Mock feature flag to return empty value
    Map<String, String> flags = new HashMap<>();
    flags.put("databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "");
    DatabricksDriverFeatureFlagsContextFactory.setFeatureFlagsContext(connectionContext, flags);

    // Should default to THRIFT
    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  @Test
  public void testClientTypeWhenFeatureFlagNotFound() throws DatabricksSQLException {
    String url =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;EnableArrow=1;EnableQueryResultDownload=1";
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, properties);

    // Mock feature flag context with no matching flag
    Map<String, String> flags = new HashMap<>();
    flags.put("some.other.flag", "true");
    DatabricksDriverFeatureFlagsContextFactory.setFeatureFlagsContext(connectionContext, flags);

    // Should default to THRIFT
    assertEquals(DatabricksClientType.THRIFT, connectionContext.getClientType());
  }

  // ===== Parameterized Decision Matrix Test =====

  @ParameterizedTest
  @CsvSource({
    "true, null, 1, 1, true, THRIFT", // AllPurposeCluster always returns THRIFT
    "true, null, 1, 1, false, THRIFT", // AllPurposeCluster always returns THRIFT
    "false, 1, 1, 1, true, THRIFT", // Explicit useThriftClient=1 returns THRIFT
    "false, 0, 1, 1, true, SEA", // Explicit useThriftClient=0 returns SEA
    "false, 0, 1, 1, false, SEA", // Explicit useThriftClient=0 returns SEA (ignores flag)
    "false, null, 0, 1, true, SEA", // Arrow param ignored (deprecated) + CloudFetch enabled +
    // flag=true → SEA
    "false, null, 1, 0, true, SEA", // CloudFetch setting does not override flag=true
    "false, null, 1, 1, true, SEA", // All enabled + flag=true returns SEA
    "false, null, 1, 1, false, THRIFT", // All enabled + flag=false returns THRIFT
    "false, null, 0, 0, true, SEA", // CloudFetch and Arrow params do not override flag=true
  })
  public void testClientTypeDecisionMatrix(
      boolean isCluster,
      String useThriftClient,
      int enableArrow,
      int enableCloudFetch,
      boolean featureFlagEnabled,
      DatabricksClientType expectedClientType)
      throws DatabricksSQLException {

    String httpPath =
        isCluster
            ? "sql/protocolv1/o/9999999999999999/9999999999999999999"
            : "/sql/1.0/warehouses/9999999999999999";

    StringBuilder urlBuilder =
        new StringBuilder(
            "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;");
    urlBuilder.append("httpPath=").append(httpPath).append(";");

    if (useThriftClient != null && !useThriftClient.equals("null")) {
      urlBuilder.append("UseThriftClient=").append(useThriftClient).append(";");
    }
    urlBuilder.append("EnableArrow=").append(enableArrow).append(";");
    urlBuilder.append("EnableQueryResultDownload=").append(enableCloudFetch).append(";");

    String url = urlBuilder.toString();
    DatabricksConnectionContext connectionContext =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, properties);

    // Set up feature flag
    Map<String, String> flags = new HashMap<>();
    flags.put(
        "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc",
        String.valueOf(featureFlagEnabled));
    DatabricksDriverFeatureFlagsContextFactory.setFeatureFlagsContext(connectionContext, flags);

    assertEquals(expectedClientType, connectionContext.getClientType());
  }

  @Test
  public void testDisableOauthRefreshTokenParam() throws DatabricksSQLException {
    // Default should be true (offline_access not requested by default)
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertTrue(ctx.getDisableOauthRefreshToken());

    // Explicitly disable = 0 via URL
    String urlWithDisableOff =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;DisableOauthRefreshToken=0";
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithDisableOff, properties);
    assertFalse(ctx.getDisableOauthRefreshToken());

    // Explicitly enable = 1 via URL
    String urlWithDisableOn =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999;DisableOauthRefreshToken=1";
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithDisableOn, properties);
    assertTrue(ctx.getDisableOauthRefreshToken());

    // Via Properties
    Properties props = new Properties();
    props.setProperty("password", "passwd");
    props.setProperty("DisableOauthRefreshToken", "0");
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    assertFalse(ctx.getDisableOauthRefreshToken());
  }

  @Test
  public void testSeaResponseCompressionDefaultsToDisabledAndCanBeEnabled()
      throws DatabricksSQLException {
    DatabricksConnectionContext defaultContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertFalse(defaultContext.isSeaResponseCompressionEnabled());

    String compressionEnabledUrl = TestConstants.VALID_URL_1 + ";EnableSeaResponseCompression=1";
    DatabricksConnectionContext enabledContext =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(compressionEnabledUrl, properties);
    assertTrue(enabledContext.isSeaResponseCompressionEnabled());
  }

  @Test
  public void testEnableTokenFederation() throws DatabricksSQLException {
    // Test default value (should be enabled by default)
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertTrue(ctx.isTokenFederationEnabled()); // Default should be true

    // Test via URL parameter - enabled
    String urlWithTokenFederationEnabled =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;httpPath=/sql/1.0/warehouses/999999999;EnableTokenFederation=1";
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithTokenFederationEnabled, properties);
    assertTrue(ctx.isTokenFederationEnabled());

    // Test via URL parameter - disabled
    String urlWithTokenFederationDisabled =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;httpPath=/sql/1.0/warehouses/999999999;EnableTokenFederation=0";
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithTokenFederationDisabled, properties);
    assertFalse(ctx.isTokenFederationEnabled());

    // Test via Properties - enabled
    Properties props = new Properties();
    props.setProperty("password", "passwd");
    props.setProperty("EnableTokenFederation", "1");
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    assertTrue(ctx.isTokenFederationEnabled());

    // Test via Properties - disabled
    props = new Properties();
    props.setProperty("password", "passwd");
    props.setProperty("EnableTokenFederation", "0");
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    assertFalse(ctx.isTokenFederationEnabled());
  }

  @Test
  public void testIsCloudFetchEnabled() throws DatabricksSQLException {
    // Test default value (should be enabled by default)
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertTrue(ctx.isCloudFetchEnabled()); // Default should be true

    // Test via URL parameter - enabled
    String urlWithCloudFetchEnabled =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;httpPath=/sql/1.0/warehouses/999999999;EnableQueryResultDownload=1";
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithCloudFetchEnabled, properties);
    assertTrue(ctx.isCloudFetchEnabled());

    // Test via URL parameter - disabled
    String urlWithCloudFetchDisabled =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;httpPath=/sql/1.0/warehouses/999999999;EnableQueryResultDownload=0";
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithCloudFetchDisabled, properties);
    assertFalse(ctx.isCloudFetchEnabled());

    // Test via Properties - enabled
    Properties props = new Properties();
    props.setProperty("password", "passwd");
    props.setProperty("EnableQueryResultDownload", "1");
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    assertTrue(ctx.isCloudFetchEnabled());

    // Test via Properties - disabled
    props = new Properties();
    props.setProperty("password", "passwd");
    props.setProperty("EnableQueryResultDownload", "0");
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    assertFalse(ctx.isCloudFetchEnabled());
  }

  // ===== Inline Streaming Configuration Tests =====

  @Test
  public void testIsInlineStreamingEnabledDefault() throws DatabricksSQLException {
    // Test default value (should be enabled by default - "1")
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertTrue(ctx.isInlineStreamingEnabled()); // Default should be true
  }

  @Test
  public void testIsInlineStreamingEnabledDisabled() throws DatabricksSQLException {
    // Test via URL parameter - disabled
    String urlWithStreamingDisabled =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;httpPath=/sql/1.0/warehouses/999999999;EnableInlineStreaming=0";
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithStreamingDisabled, properties);
    assertFalse(ctx.isInlineStreamingEnabled());

    // Test via Properties - disabled
    Properties props = new Properties();
    props.setProperty("password", "passwd");
    props.setProperty("EnableInlineStreaming", "0");
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    assertFalse(ctx.isInlineStreamingEnabled());
  }

  @Test
  public void testGetThriftMaxBatchesInMemoryDefault() throws DatabricksSQLException {
    // Test default value (should be 3)
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertEquals(3, ctx.getThriftMaxBatchesInMemory());
  }

  @Test
  public void testGetThriftMaxBatchesInMemoryCustom() throws DatabricksSQLException {
    // Test custom value via URL
    String urlWithCustomBatches =
        "jdbc:databricks://sample-host.18.azuredatabricks.net:9999/default;httpPath=/sql/1.0/warehouses/999999999;ThriftMaxBatchesInMemory=5";
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(urlWithCustomBatches, properties);
    assertEquals(5, ctx.getThriftMaxBatchesInMemory());

    // Test custom value via Properties
    Properties props = new Properties();
    props.setProperty("password", "passwd");
    props.setProperty("ThriftMaxBatchesInMemory", "10");
    ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    assertEquals(10, ctx.getThriftMaxBatchesInMemory());
  }

  @Test
  public void testGetThriftMaxBatchesInMemoryInvalidFallback() throws DatabricksSQLException {
    // Test invalid value falls back to default (3)
    Properties props = new Properties();
    props.setProperty("password", "passwd");
    props.setProperty("ThriftMaxBatchesInMemory", "invalid");
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);
    assertEquals(3, ctx.getThriftMaxBatchesInMemory()); // Should fall back to default
  }

  @Test
  public void testOAuthWebServerTimeoutDefault() throws DatabricksSQLException {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertEquals(120, connectionContext.getOAuthWebServerTimeout());
  }

  @Test
  public void testOAuthWebServerTimeoutCustom() throws DatabricksSQLException {
    IDatabricksConnectionContext connectionContext =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";OAuthWebServerTimeout=300", properties);
    assertEquals(300, connectionContext.getOAuthWebServerTimeout());
  }

  // ==================== SPOG ?o= Tests ====================

  @Test
  void testBuildPropertiesMap_preservesQueryParamInHttpPath() {
    String params = "ssl=1;AuthMech=3;httpPath=/sql/1.0/warehouses/abc123?o=999;UseThriftClient=1";
    ImmutableMap<String, String> result = buildPropertiesMap(params, new Properties());

    assertEquals("/sql/1.0/warehouses/abc123?o=999", result.get("httppath"));
    assertEquals("1", result.get("usethriftclient"));
  }

  @Test
  void testBuildPropertiesMap_handlesValueWithMultipleEquals() {
    String params = "httpPath=/sql/1.0/warehouses/abc?o=999&other=foo";
    ImmutableMap<String, String> result = buildPropertiesMap(params, new Properties());

    assertEquals("/sql/1.0/warehouses/abc?o=999&other=foo", result.get("httppath"));
  }

  @Test
  void testBuildPropertiesMap_handlesValueWithNoEquals() {
    String params = "keyonly";
    ImmutableMap<String, String> result = buildPropertiesMap(params, new Properties());

    assertEquals("", result.get("keyonly"));
  }

  @Test
  void testSpogContext_extractsOrgIdFromHttpPath() throws DatabricksSQLException {
    Properties props = new Properties();
    props.put("user", "token");
    props.put("password", "test-token");
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(TestConstants.VALID_SPOG_URL_WAREHOUSE, props);

    Map<String, String> headers = ctx.getCustomHeaders();
    assertEquals("6051921418418893", headers.get("x-databricks-org-id"));
  }

  @Test
  void testSpogContext_extractsCleanWarehouseId() throws DatabricksSQLException {
    Properties props = new Properties();
    props.put("user", "token");
    props.put("password", "test-token");
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(TestConstants.VALID_SPOG_URL_WAREHOUSE, props);

    // Warehouse ID should be "abc123" not "abc123?o=6051921418418893"
    assertTrue(ctx.getComputeResource() instanceof Warehouse);
    assertEquals("abc123", ((Warehouse) ctx.getComputeResource()).getWarehouseId());
  }

  @Test
  void testSpogContext_noOrgIdWithoutQueryParam() throws DatabricksSQLException {
    Properties props = new Properties();
    props.put("user", "token");
    props.put("password", "test-token");
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, props);

    Map<String, String> headers = ctx.getCustomHeaders();
    assertTrue(headers.keySet().stream().noneMatch("x-databricks-org-id"::equalsIgnoreCase));
  }

  @ParameterizedTest
  @CsvSource({
    "sql/protocolv1/o/6051921418418893/0528-cluster, 6051921418418893",
    "/sql/protocolv1/o/6051921418418893/0528-cluster, 6051921418418893",
    "/sql/protocolv1/o/9007199254740993/0528-cluster, 9007199254740993",
    "/sql/protocolv1/o/000123/0528-cluster, 000123",
    "/sql/protocolv1/o/123/0528-cluster?o=456, 456",
    "sql/protocolv1/o/123/0528-cluster?o=456, 456",
    "/sql/protocolv1/o/123/0528-cluster?o=fromquery, fromquery",
    "/sql/protocolv1/o/456/0528-cluster?o=123&x=a|b,",
    "/sql/protocolv1/o/123/0528-cluster?o=, 123",
    "/sql/protocolv1/o/123/0528-cluster?other=456, 123",
    "/sql/protocolv1/o/123/0528-cluster/extra, 123",
    "/sql/protocolv1/o/not-numeric/0528-cluster,",
    "/sql/protocolv1/o/123abc/0528-cluster,",
    "/sql/protocolv1/o/-123/0528-cluster,",
    "/sql/protocolv1/o/123/?other=456,",
    "/sql/1.0/warehouses/abc123,",
    "/sql/1.0/warehouses/abc123?path=/sql/protocolv1/o/123/0528-cluster,",
    "/other/sql/protocolv1/o/123/0528-cluster,"
  })
  void testSpogContext_clusterPathOrgId(String httpPath, String expectedOrgId)
      throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            "jdbc:databricks://host/default;ssl=1;AuthMech=3;httpPath=" + httpPath, properties);

    if (expectedOrgId == null) {
      assertTrue(
          ctx.getCustomHeaders().keySet().stream()
              .noneMatch("x-databricks-org-id"::equalsIgnoreCase));
    } else {
      assertEquals(expectedOrgId, ctx.getCustomHeaders().get("x-databricks-org-id"));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "http.header.x-databricks-org-id, /sql/protocolv1/o/123/0528-cluster",
    "http.header.x-databricks-org-id, /sql/protocolv1/o/123/0528-cluster?o=456",
    "http.header.X-Databricks-Org-Id, /sql/protocolv1/o/123/0528-cluster",
    "http.header.X-Databricks-Org-Id, /sql/protocolv1/o/123/0528-cluster?o=456",
    "HTTP.HEADER.X-Databricks-Org-Id, /sql/protocolv1/o/123/0528-cluster",
    "HTTP.HEADER.X-Databricks-Org-Id, /sql/protocolv1/o/123/0528-cluster?o=456"
  })
  void testSpogContext_explicitHeaderBeatsClusterPath(String headerProperty, String httpPath)
      throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            "jdbc:databricks://host/default;ssl=1;AuthMech=3;"
                + "httpPath="
                + httpPath
                + ";"
                + headerProperty
                + "=fromheader",
            properties);

    Map<String, String> headers = ctx.getCustomHeaders();
    assertEquals(
        1L, headers.keySet().stream().filter("x-databricks-org-id"::equalsIgnoreCase).count());
    headers.entrySet().stream()
        .filter(entry -> "x-databricks-org-id".equalsIgnoreCase(entry.getKey()))
        .forEach(entry -> assertEquals("fromheader", entry.getValue()));
  }

  @Test
  void testSpogContext_explicitHeaderTakesPrecedence() throws DatabricksSQLException {
    String url =
        "jdbc:databricks://host/default;ssl=1;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/abc123?o=frompath;"
            + "http.header.x-databricks-org-id=fromheader";
    Properties props = new Properties();
    props.put("user", "token");
    props.put("password", "test-token");
    IDatabricksConnectionContext ctx = DatabricksConnectionContext.parse(url, props);

    Map<String, String> headers = ctx.getCustomHeaders();
    assertEquals("fromheader", headers.get("x-databricks-org-id"));
  }

  @Test
  public void testDefaultGetterCoverage() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    // Exercise default-value getters for coverage
    assertNull(ctx.getPassThroughAccessToken());
    assertTrue(ctx.getLogFileSize() > 0);
    assertTrue(ctx.getLogFileCount() > 0);
    assertNotNull(ctx.shouldRetryTemporarilyUnavailableError());
    assertNotNull(ctx.shouldRetryRateLimitError());
    assertTrue(ctx.getTemporarilyUnavailableRetryTimeout() >= 0);
    assertTrue(ctx.getRateLimitRetryTimeout() >= 0);
    assertTrue(ctx.getApiRetryTimeout() >= 0);
    assertFalse(ctx.enableShowCommandsForGetFunctions());
    assertFalse(ctx.treatMetadataCatalogNameAsPattern());
  }

  @ParameterizedTest(name = "cluster={0}, serverSea={1}")
  @CsvSource({"false, true", "false, false", "false,", "true, true", "true, false", "true,"})
  public void testBoundedSeaApiDefaultsEnabledRegardlessOfServerFlag(
      boolean cluster, String serverFlag) throws DatabricksSQLException {
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(
                cluster ? TestConstants.VALID_CLUSTER_URL : TestConstants.VALID_URL_1, properties);
    Map<String, String> flags = new HashMap<>();
    if (serverFlag != null) {
      flags.put(
          "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", serverFlag);
    }
    setFeatureFlagsContext(ctx, flags);

    assertTrue(ctx.isBoundedSeaApiEnabled());
  }

  @Test
  public void testNativeMetadataViaSea_serverFlagEnabled_warehouseReturnsTrue()
      throws DatabricksSQLException {
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);

    Map<String, String> flags = new HashMap<>();
    flags.put("databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "true");
    setFeatureFlagsContext(ctx, flags);

    assertEquals("1", DatabricksJdbcUrlParams.USE_BOUNDED_SEA_API.getDefaultValue());
    assertEquals("1", DatabricksJdbcUrlParams.ENABLE_THRIFT_NATIVE_METADATA.getDefaultValue());
    assertTrue(ctx.isBoundedSeaApiEnabled());
    assertTrue(ctx.isThriftNativeMetadataEnabled());
  }

  @Test
  public void testNativeMetadataViaSea_serverFlagDisabled_warehouseReturnsFalse()
      throws DatabricksSQLException {
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);

    Map<String, String> flags = new HashMap<>();
    flags.put("databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "false");
    setFeatureFlagsContext(ctx, flags);

    assertTrue(ctx.isBoundedSeaApiEnabled());
    assertFalse(ctx.isThriftNativeMetadataEnabled());
  }

  @Test
  public void testNativeMetadataViaSea_serverFlagEnabled_clusterIgnored()
      throws DatabricksSQLException {
    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(TestConstants.VALID_CLUSTER_URL, properties);

    Map<String, String> flags = new HashMap<>();
    flags.put("databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "true");
    setFeatureFlagsContext(ctx, flags);

    assertTrue(ctx.isBoundedSeaApiEnabled());
    assertFalse(ctx.isThriftNativeMetadataEnabled());
  }

  @Test
  public void testNativeMetadataViaSea_explicitParamsOverrideServerFlag()
      throws DatabricksSQLException {
    DatabricksConnectionContext enabledCtx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(
                TestConstants.VALID_URL_1 + ";UseBoundedSeaApi=1;EnableThriftNativeMetadata=1",
                properties);
    DatabricksConnectionContext disabledCtx =
        (DatabricksConnectionContext)
            DatabricksConnectionContext.parse(
                TestConstants.VALID_URL_1 + ";UseBoundedSeaApi=0;EnableThriftNativeMetadata=0",
                properties);

    Map<String, String> disabledFlag = new HashMap<>();
    disabledFlag.put(
        "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "false");
    setFeatureFlagsContext(enabledCtx, disabledFlag);
    Map<String, String> enabledFlag = new HashMap<>();
    enabledFlag.put(
        "databricks.partnerplatform.clientConfigsFeatureFlags.enableSqlExecForJdbc", "true");
    setFeatureFlagsContext(disabledCtx, enabledFlag);

    assertTrue(enabledCtx.isBoundedSeaApiEnabled());
    assertTrue(enabledCtx.isThriftNativeMetadataEnabled());
    assertFalse(disabledCtx.isBoundedSeaApiEnabled());
    assertFalse(disabledCtx.isThriftNativeMetadataEnabled());
  }

  // ---------------------------------------------------------------------------
  // Geospatial flag independence from complex datatype flag
  // ---------------------------------------------------------------------------

  @Test
  public void testGeospatialEnabled_complexDisabled() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";EnableGeoSpatialSupport=1;EnableComplexDatatypeSupport=0",
            properties);
    assertTrue(ctx.isGeoSpatialSupportEnabled());
    assertFalse(ctx.isComplexDatatypeSupportEnabled());
  }

  @Test
  public void testGeospatialDisabled_complexEnabled() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";EnableGeoSpatialSupport=0;EnableComplexDatatypeSupport=1",
            properties);
    assertFalse(ctx.isGeoSpatialSupportEnabled());
    assertTrue(ctx.isComplexDatatypeSupportEnabled());
  }

  @Test
  public void testGeospatialAndComplexBothEnabled() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";EnableGeoSpatialSupport=1;EnableComplexDatatypeSupport=1",
            properties);
    assertTrue(ctx.isGeoSpatialSupportEnabled());
    assertTrue(ctx.isComplexDatatypeSupportEnabled());
  }

  @Test
  public void testGeospatialAndComplexBothDisabled() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";EnableGeoSpatialSupport=0;EnableComplexDatatypeSupport=0",
            properties);
    assertFalse(ctx.isGeoSpatialSupportEnabled());
    assertFalse(ctx.isComplexDatatypeSupportEnabled());
  }

  @Test
  public void testGeospatialDefaultEnabled() throws DatabricksSQLException {
    // Neither flag set — geospatial defaults to enabled, complex datatypes to disabled
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertTrue(ctx.isGeoSpatialSupportEnabled());
    assertFalse(ctx.isComplexDatatypeSupportEnabled());
  }

  @Test
  public void testStrictGetObjectConversionDefaultsToDisabled() throws DatabricksSQLException {
    assertFalse(
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties)
            .isStrictGetObjectConversionEnabled());
    assertTrue(
        DatabricksConnectionContext.parse(
                TestConstants.VALID_URL_1 + ";EnableStrictGetObjectConversion=1", properties)
            .isStrictGetObjectConversionEnabled());
  }

  // ---------------------------------------------------------------------------
  // Client type selection with Thrift-native metadata parameters
  // ---------------------------------------------------------------------------

  @Test
  public void testTreatCatalogAsPattern1_forcesThrift() throws DatabricksSQLException {
    // TreatMetadataCatalogNameAsPattern=1 without UseThriftClient → forces Thrift
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";TreatMetadataCatalogNameAsPattern=1", properties);
    assertEquals(DatabricksClientType.THRIFT, ctx.getClientType());
  }

  @Test
  public void testTreatCatalogAsPattern1_withExplicitSEA_honoursSEA()
      throws DatabricksSQLException {
    // UseThriftClient=0 (explicit SEA) + TreatMetadataCatalogNameAsPattern=1 → SEA wins
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";UseThriftClient=0;TreatMetadataCatalogNameAsPattern=1",
            properties);
    assertEquals(DatabricksClientType.SEA, ctx.getClientType());
  }

  @Test
  public void testTreatCatalogAsPattern0_doesNotForceThrift() throws DatabricksSQLException {
    // TreatMetadataCatalogNameAsPattern=0 (default, literal match) with explicit SEA → stays SEA
    // Proves our new check doesn't trigger for the default/disabled value
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_2 + ";TreatMetadataCatalogNameAsPattern=0",
            properties_with_pwd);
    assertEquals(DatabricksClientType.SEA, ctx.getClientType());
  }

  @Test
  public void testNoMetadataParams_defaultBehavior() throws DatabricksSQLException {
    // No metadata params, no UseThriftClient → other checks decide (Arrow, CF, SAFE flag).
    // VALID_URL_1 has no UseThriftClient and no SAFE flag in tests, so downstream
    // checks (Arrow disabled, CF disabled, no flag) fall through to Thrift default.
    // This tests that our metadata param check doesn't interfere with the default path.
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertEquals(DatabricksClientType.THRIFT, ctx.getClientType());
  }

  @Test
  public void testTreatCatalogAsPatternTrueString_doesNotForceThrift()
      throws DatabricksSQLException {
    // "true" is not "1" — our check uses .equals("1"), so "true" doesn't trigger it.
    // With explicit SEA (VALID_URL_2), should stay SEA.
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_2 + ";TreatMetadataCatalogNameAsPattern=true",
            properties_with_pwd);
    assertEquals(DatabricksClientType.SEA, ctx.getClientType());
  }

  @Test
  public void testTreatCatalogAsPattern1_withExplicitSEA_treatCatalogStillTrue()
      throws DatabricksSQLException {
    // Even though SEA is forced, TreatMetadataCatalogNameAsPattern=1 should still report true
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";UseThriftClient=0;TreatMetadataCatalogNameAsPattern=1",
            properties);
    assertEquals(DatabricksClientType.SEA, ctx.getClientType());
    assertTrue(ctx.treatMetadataCatalogNameAsPattern());
  }

  // =========================================================================
  // Heartbeat configuration
  // =========================================================================

  @Test
  public void testHeartbeatDisabledByDefault() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertFalse(ctx.isHeartbeatEnabled());
  }

  @Test
  public void testHeartbeatEnabled() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";EnableHeartbeat=1", properties);
    assertTrue(ctx.isHeartbeatEnabled());
  }

  @Test
  public void testHeartbeatIntervalDefault() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, properties);
    assertEquals(60, ctx.getHeartbeatIntervalSeconds());
  }

  @Test
  public void testHeartbeatIntervalCustom() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";HeartbeatIntervalSeconds=30", properties);
    assertEquals(30, ctx.getHeartbeatIntervalSeconds());
  }

  @Test
  public void testHeartbeatIntervalZeroDefaultsTo60() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";HeartbeatIntervalSeconds=0", properties);
    assertEquals(60, ctx.getHeartbeatIntervalSeconds());
  }

  @Test
  public void testHeartbeatIntervalNegativeDefaultsTo60() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";HeartbeatIntervalSeconds=-5", properties);
    assertEquals(60, ctx.getHeartbeatIntervalSeconds());
  }

  @Test
  public void testHeartbeatIntervalLargeValueAcceptedWithWarning() throws DatabricksSQLException {
    // Values > 3600 are accepted but log a warning
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";HeartbeatIntervalSeconds=7200", properties);
    assertEquals(7200, ctx.getHeartbeatIntervalSeconds());
  }

  @Test
  public void testHeartbeatExplicitlyDisabled() throws DatabricksSQLException {
    IDatabricksConnectionContext ctx =
        DatabricksConnectionContext.parse(
            TestConstants.VALID_URL_1 + ";EnableHeartbeat=0", properties);
    assertFalse(ctx.isHeartbeatEnabled());
  }

  @Test
  public void testHeartbeatInterfaceDefaultDisabled() {
    // IDatabricksConnectionContext default methods
    IDatabricksConnectionContext defaultCtx =
        org.mockito.Mockito.mock(
            IDatabricksConnectionContext.class, org.mockito.Mockito.CALLS_REAL_METHODS);
    assertFalse(defaultCtx.isHeartbeatEnabled());
    assertEquals(60, defaultCtx.getHeartbeatIntervalSeconds());
  }

  // ===== OAuth M2M credentials from user/password (issue #1132) =====

  private static final String OAUTH_M2M_BASE_URL =
      "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=11;Auth_Flow=1;"
          + "httpPath=/sql/1.0/warehouses/9999999999999999";

  @Test
  public void testOAuthSecretFallsBackToPassword() throws DatabricksSQLException {
    // OAuth2Secret not set; the client secret should be read from the JDBC password field
    // so BI tools (e.g. DBeaver) can mask it instead of exposing it in the URL.
    Properties props = new Properties();
    props.setProperty("password", "my-oauth-secret");

    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(OAUTH_M2M_BASE_URL, props);
    assertEquals("my-oauth-secret", ctx.getClientSecret());
  }

  @Test
  public void testOAuthSecretFallsBackToPwd() throws DatabricksSQLException {
    // pwd is an accepted alias for password (mirrors getToken()).
    Properties props = new Properties();
    props.setProperty("pwd", "pwd-secret");

    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(OAUTH_M2M_BASE_URL, props);
    assertEquals("pwd-secret", ctx.getClientSecret());
  }

  @Test
  public void testExplicitOAuthSecretWinsOverPassword() throws DatabricksSQLException {
    // When OAuth2Secret is explicitly set it takes precedence over the password fallback,
    // preserving backward compatibility for existing URLs.
    String url = OAUTH_M2M_BASE_URL + ";OAuth2Secret=explicit-secret";
    Properties props = new Properties();
    props.setProperty("password", "password-secret");

    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, props);
    assertEquals("explicit-secret", ctx.getClientSecret());
  }

  @Test
  public void testOAuthClientIdFallsBackToUser() throws DatabricksSQLException {
    // OAuth2ClientId not set; the client id should be read from the JDBC user field.
    Properties props = new Properties();
    props.setProperty("user", "my-client-id");
    props.setProperty("password", "my-oauth-secret");

    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(OAUTH_M2M_BASE_URL, props);
    assertEquals("my-client-id", ctx.getNullableClientId());
    assertEquals("my-client-id", ctx.getClientId());
  }

  @Test
  public void testOAuthClientIdFallsBackToUid() throws DatabricksSQLException {
    // uid (non-"token") is accepted as the client id in OAuth mode.
    String url = OAUTH_M2M_BASE_URL + ";UID=uid-client-id";
    Properties props = new Properties();
    props.setProperty("password", "my-oauth-secret");

    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, props);
    assertEquals("uid-client-id", ctx.getNullableClientId());
  }

  @Test
  public void testExplicitOAuthClientIdWinsOverUser() throws DatabricksSQLException {
    String url = OAUTH_M2M_BASE_URL + ";OAuth2ClientId=explicit-client-id";
    Properties props = new Properties();
    props.setProperty("user", "user-client-id");
    props.setProperty("password", "my-oauth-secret");

    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, props);
    assertEquals("explicit-client-id", ctx.getNullableClientId());
  }

  @Test
  public void testOAuthClientIdIgnoresTokenUser() throws DatabricksSQLException {
    // "token" is the reserved PAT username sentinel and must not be treated as a client id.
    Properties props = new Properties();
    props.setProperty("user", "token");

    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(OAUTH_M2M_BASE_URL, props);
    assertNull(ctx.getNullableClientId());
  }

  @Test
  public void testPatModeDoesNotReadSecretFromPassword() throws DatabricksSQLException {
    // AuthMech=3 (PAT): the OAuth client secret fallback must not kick in; getClientSecret
    // stays null and the password remains the PAT token.
    String url =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=3;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999";
    Properties props = new Properties();
    props.setProperty("password", "my-pat-token");

    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, props);
    assertNull(ctx.getClientSecret());
    assertEquals("my-pat-token", ctx.getToken());
  }

  @Test
  public void testUidOAuthClientIdAllowedInOAuthMode() throws DatabricksSQLException {
    // A non-"token" UID must be allowed in OAuth mode (it is the client id), whereas in PAT
    // mode it is still rejected (covered by testUidValidation_InvalidUidValue).
    String url = OAUTH_M2M_BASE_URL + ";UID=some-client-id";
    Properties props = new Properties();
    props.setProperty("password", "my-oauth-secret");

    assertDoesNotThrow(() -> DatabricksConnectionContext.parse(url, props));
  }

  @Test
  public void testBrowserAuthDoesNotReadCredsFromUserPassword() throws DatabricksSQLException {
    // U2M browser flow (Auth_Flow=2) must NOT pick up user/password as the OAuth client
    // id/secret — doing so would silently turn a public-client PKCE flow into a confidential
    // client. The fallback is scoped to M2M client-credentials only (issue #1132).
    String url =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=11;Auth_Flow=2;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999";
    Properties props = new Properties();
    props.setProperty("user", "some-user");
    props.setProperty("password", "some-password");

    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, props);
    assertNull(ctx.getClientSecret());
    assertNull(ctx.getNullableClientId());
  }

  @Test
  public void testRefreshTokenFlowDoesNotReadCredsFromUserPassword() throws DatabricksSQLException {
    // Token-passthrough / refresh flow (Auth_Flow=0) must NOT pick up user/password as the OAuth
    // client id/secret. The fallback is scoped to M2M client-credentials only (issue #1132).
    String url =
        "jdbc:databricks://sample-host.cloud.databricks.com:9999/default;AuthMech=11;Auth_Flow=0;"
            + "httpPath=/sql/1.0/warehouses/9999999999999999";
    Properties props = new Properties();
    props.setProperty("user", "some-user");
    props.setProperty("password", "some-password");

    DatabricksConnectionContext ctx =
        (DatabricksConnectionContext) DatabricksConnectionContext.parse(url, props);
    assertNull(ctx.getClientSecret());
    assertNull(ctx.getNullableClientId());
  }

  @Test
  public void testBatchedInsertsEnabledByDefault() throws DatabricksSQLException {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, new Properties());

    assertTrue(context.isBatchedInsertsEnabled());
  }

  @ParameterizedTest
  @CsvSource({"0, false", "1, true", "true, false"})
  public void testBatchedInsertsConnectionProperty(String value, boolean expected)
      throws DatabricksSQLException {
    String url = TestConstants.VALID_URL_1 + ";EnableBatchedInserts=" + value;

    IDatabricksConnectionContext context = DatabricksConnectionContext.parse(url, new Properties());

    assertEquals(expected, context.isBatchedInsertsEnabled());
  }

  @Test
  public void testNativeBatchingEnabledByDefault() throws DatabricksSQLException {
    IDatabricksConnectionContext context =
        DatabricksConnectionContext.parse(TestConstants.VALID_URL_1, new Properties());

    assertTrue(context.isNativeBatchingEnabled());
  }

  @ParameterizedTest
  @CsvSource({"0, false", "1, true", "true, false"})
  public void testNativeBatchingConnectionProperty(String value, boolean expected)
      throws DatabricksSQLException {
    String url = TestConstants.VALID_URL_1 + ";EnableNativeBatching=" + value;

    IDatabricksConnectionContext context = DatabricksConnectionContext.parse(url, new Properties());

    assertEquals(expected, context.isNativeBatchingEnabled());
  }
}
