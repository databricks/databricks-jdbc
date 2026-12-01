package com.databricks.jdbc.dbclient.impl.common;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.databricks.jdbc.api.internal.IDatabricksConnectionContext;
import com.databricks.jdbc.common.DatabricksJdbcConstants;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PollingConnectionManagerWiringTest {
  @ParameterizedTest
  @ValueSource(strings = {"default", "test-environment", "self-signed", "custom-registry"})
  void everyTlsConfigurationUsesPollingConnectionManager(String configuration) throws Exception {
    String classpath =
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    Path output = Files.createTempFile("poll-manager-wiring-", ".log");
    Process child = null;
    try {
      ProcessBuilder builder =
          new ProcessBuilder(
                  new File(System.getProperty("java.home"), "bin/java").getPath(),
                  "-cp",
                  classpath,
                  WiringProbe.class.getName(),
                  configuration)
              .redirectErrorStream(true)
              .redirectOutput(output.toFile());
      builder
          .environment()
          .put(
              DatabricksJdbcConstants.IS_JDBC_TEST_ENV,
              Boolean.toString("test-environment".equals(configuration)));
      child = builder.start();
      assertTrue(child.waitFor(30, TimeUnit.SECONDS), "Wiring probe did not exit");
      assertEquals(
          0,
          child.exitValue(),
          configuration + ": " + new String(Files.readAllBytes(output), StandardCharsets.UTF_8));
    } finally {
      if (child != null && child.isAlive()) {
        child.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
      }
      Files.deleteIfExists(output);
    }
  }

  public static class WiringProbe {
    public static void main(String[] args) throws Exception {
      String configuration = args[0];
      IDatabricksConnectionContext context = mock(IDatabricksConnectionContext.class);
      when(context.checkCertificateRevocation()).thenReturn("default".equals(configuration));
      when(context.allowSelfSignedCerts()).thenReturn("self-signed".equals(configuration));
      try (PoolingHttpClientConnectionManager manager =
          ConfiguratorUtils.getBaseConnectionManager(context)) {
        assertInstanceOf(PollingConnectionManager.class, manager);
      }
    }
  }
}
