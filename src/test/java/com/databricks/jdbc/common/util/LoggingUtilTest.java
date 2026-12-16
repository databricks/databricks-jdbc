package com.databricks.jdbc.common.util;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.databricks.jdbc.common.LogLevel;
import com.databricks.jdbc.log.JdbcLoggerFactory;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class LoggingUtilTest {
  @Test
  void testSetupLogger() {
    assertDoesNotThrow(() -> LoggingUtil.setupLogger("test", 1, 1, LogLevel.DEBUG));
    assertDoesNotThrow(() -> LoggingUtil.setupLogger("test.log", 1, 1, LogLevel.DEBUG));
  }

  @Test
  void testSetupLoggerWithOffLevel() {
    // When log level is OFF, setupLogger configures the parent logger with Level.OFF without
    // creating a handler, leaving a later enabled connection free to initialize logging.
    // This should not throw an exception even if the log path is not writable.
    assertDoesNotThrow(() -> LoggingUtil.setupLogger("/", 1, 1, LogLevel.OFF));
    assertDoesNotThrow(() -> LoggingUtil.setupLogger("/invalid/path", 1, 1, LogLevel.OFF));
  }

  @ParameterizedTest
  @ValueSource(strings = {"writable", "stdout", "unwritable", "unwritable-warn", "off"})
  void testJulSetupInFreshJvm(String destination, @TempDir Path tempDir) throws Exception {
    Path readOnlyParent = null;
    Set<PosixFilePermission> originalPermissions = null;
    try {
      Path logDir = tempDir.resolve("logs");
      boolean unwritable = destination.startsWith("unwritable");
      IOException cause = null;
      if (destination.equals("writable")) {
        Files.createDirectory(logDir);
      } else if (unwritable) {
        readOnlyParent = Files.createDirectory(tempDir.resolve("readonly"));
        assumeTrue(
            Files.getFileAttributeView(readOnlyParent, PosixFileAttributeView.class) != null,
            "POSIX permissions are unavailable");
        originalPermissions = Files.getPosixFilePermissions(readOnlyParent);
        Files.setPosixFilePermissions(readOnlyParent, PosixFilePermissions.fromString("r-xr-xr-x"));
        assumeFalse(
            Files.isWritable(readOnlyParent), "read-only directory is writable by this user");
        logDir = readOnlyParent.resolve("logs");
        assertTrue(Files.notExists(logDir), "log directory existence must be known");
        // The filesystem provider determines the exception type and message.
        Path failedDirectory = logDir;
        cause = assertThrows(IOException.class, () -> Files.createDirectories(failedDirectory));
      }

      String logPath = destination.equals("stdout") ? "STDOUT" : logDir.toString();
      Path stdout = tempDir.resolve("stdout.txt");
      Path stderr = tempDir.resolve("stderr.txt");
      Process process =
          new ProcessBuilder(
                  Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                  "-Dcom.databricks.jdbc.loggerImpl=JDKLOGGER",
                  "-cp",
                  System.getProperty(
                      "surefire.test.class.path", System.getProperty("java.class.path")),
                  JulSetupProbe.class.getName(),
                  logPath,
                  destination.equals("off")
                      ? "OFF"
                      : destination.equals("unwritable-warn") ? "WARN" : "TRACE")
              .redirectOutput(stdout.toFile())
              .redirectError(stderr.toFile())
              .start();
      if (!process.waitFor(30, TimeUnit.SECONDS)) {
        process.destroyForcibly();
        throw new AssertionError("Logging probe did not exit");
      }
      String out = Files.readString(stdout);
      String err = Files.readString(stderr);
      assertEquals(0, process.exitValue(), err);
      if (destination.equals("writable")) {
        assertTrue(
            Files.readString(logDir.resolve("databricks_jdbc.log"))
                .contains("probe driver message"));
        assertTrue(out.isEmpty(), out);
        assertTrue(err.isEmpty(), err);
      } else if (destination.equals("off")) {
        assertTrue(out.isEmpty(), out);
        assertTrue(err.isEmpty(), err);
        assertFalse(Files.exists(logDir));
      } else {
        assertTrue(out.contains("probe driver message"), out);
        if (unwritable) {
          assertEquals(
              "Error creating log directory "
                  + logPath
                  + " for JUL logging: "
                  + cause.getClass().getName()
                  + ": "
                  + cause.getMessage()
                  + "; logging to stdout."
                  + System.lineSeparator(),
              err);
          assertFalse(Files.exists(logDir));
        } else {
          assertTrue(err.isEmpty(), err);
        }
      }
    } finally {
      if (originalPermissions != null) {
        Files.setPosixFilePermissions(readOnlyParent, originalPermissions);
      }
    }
  }

  public static class JulSetupProbe {
    public static void main(String[] args) throws IOException {
      LoggingUtil.setupLogger(args[0], 1, 1, LogLevel.valueOf(args[1]));
      JdbcLoggerFactory.getLogger(LoggingUtilTest.class).warn("probe driver message");
    }
  }

  @ParameterizedTest
  @MethodSource("logLevelToJulLevelProvider")
  void testToJulLevel(LogLevel input, Level expected) {
    LoggingUtil loggingUtil = new LoggingUtil(); // test constructor
    assertEquals(expected, loggingUtil.toJulLevel(input));
  }

  static Stream<Arguments> logLevelToJulLevelProvider() {
    return Stream.of(
        org.junit.jupiter.params.provider.Arguments.of(LogLevel.DEBUG, Level.FINE),
        org.junit.jupiter.params.provider.Arguments.of(LogLevel.ERROR, Level.SEVERE),
        org.junit.jupiter.params.provider.Arguments.of(LogLevel.FATAL, Level.SEVERE),
        org.junit.jupiter.params.provider.Arguments.of(LogLevel.INFO, Level.INFO),
        org.junit.jupiter.params.provider.Arguments.of(LogLevel.TRACE, Level.FINEST),
        org.junit.jupiter.params.provider.Arguments.of(LogLevel.WARN, Level.WARNING),
        org.junit.jupiter.params.provider.Arguments.of(LogLevel.OFF, Level.OFF));
  }
}
