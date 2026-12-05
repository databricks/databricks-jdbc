package com.databricks.jdbc.common.util;

import java.util.regex.Pattern;

/**
 * This class consists of utility functions with respect to wildcard strings that are required in
 * building SQL queries
 */
public class WildcardUtil {
  private static final String ASTERISK = "*";

  /**
   * This function checks if the input string is a "match anything" string i.e. "*"
   *
   * @param s the input string
   * @return true if the input string is "*"
   */
  public static boolean isMatchAnything(String s) {
    return ASTERISK.equals(s);
  }

  public static boolean isNullOrEmpty(String s) {
    return s == null || s.trim().isEmpty();
  }

  public static boolean isNullOrWildcard(String s) {
    return s == null || isWildcard(s) || s.equals("%");
  }

  /**
   * This function checks if the input string is a wildcard string
   *
   * @param s the input string
   * @return true if the input string is wildcard
   */
  public static boolean isWildcard(String s) {
    return s != null && s.equals(ASTERISK);
  }

  /**
   * Escapes unescaped {@code _} wildcard characters in a catalog name by prepending {@code \}.
   * Already-escaped sequences ({@code \_}) are left unchanged.
   *
   * @param catalogName the catalog name to escape
   * @return the escaped catalog name, or {@code null} if the input is {@code null}
   */
  public static String escapeCatalogName(String catalogName) {
    if (catalogName == null) {
      return null;
    }
    StringBuilder builder = new StringBuilder();
    for (int i = 0; i < catalogName.length(); i++) {
      char ch = catalogName.charAt(i);
      if (ch == '\\' && i + 1 < catalogName.length()) {
        char next = catalogName.charAt(i + 1);
        if (next == '_') {
          builder.append(ch).append(next);
          i++;
          continue;
        }
      }
      if (ch == '_') {
        builder.append('\\');
      }
      builder.append(ch);
    }
    return builder.toString();
  }

  /**
   * Strips JDBC escape sequences from a string, producing the literal value. Use this for SQL
   * identifiers (e.g. catalog names inside backticks) where JDBC wildcard semantics don't apply.
   * {@code \_} becomes {@code _}, {@code \\} becomes {@code \}, and unescaped characters (including
   * {@code %} and {@code _}) are kept as-is since they are literals in identifier context.
   *
   * @param value the string potentially containing JDBC escape sequences
   * @return the unescaped string, or {@code null} if the input is {@code null}
   */
  public static String stripJdbcEscapes(String value) {
    if (value == null) {
      return null;
    }
    StringBuilder builder = new StringBuilder();
    for (int i = 0; i < value.length(); i++) {
      char ch = value.charAt(i);
      if (ch == '\\' && i + 1 < value.length()) {
        // Escape sequence: emit the next character literally and skip the backslash
        builder.append(value.charAt(i + 1));
        i++;
      } else {
        builder.append(ch);
      }
    }
    return builder.toString();
  }

  public static String jdbcPatternToHive(String pattern) {
    if (pattern == null) {
      return null;
    }
    StringBuilder builder = new StringBuilder();
    scanJdbcPattern(
        pattern,
        (character, wildcard) -> {
          if (wildcard) {
            builder.append(character == '%' ? '*' : '.');
          } else if (character == '\\') {
            builder.append("\\\\");
          } else {
            builder.appendCodePoint(character);
          }
        });
    return builder.toString();
  }

  public static String jdbcPatternToServer(String pattern) {
    return jdbcPatternToServer(pattern, true);
  }

  public static String jdbcPatternToServer(String pattern, boolean widenQuotes) {
    if (pattern == null
        || (pattern.indexOf('\\') < 0 && (!widenQuotes || pattern.indexOf('\'') < 0))) {
      return pattern;
    }
    StringBuilder builder = new StringBuilder();
    scanJdbcPattern(
        pattern,
        (character, wildcard) -> {
          if ((wildcard && character == '%')
              || (!wildcard
                  && ("\\.*+?^$|()[]{}".indexOf(character) >= 0
                      || (widenQuotes && character == '\'')))) {
            int length = builder.length();
            if (length == 0
                || builder.charAt(length - 1) != '%'
                || (length > 1 && builder.charAt(length - 2) == '\\')) {
              builder.append('%');
            }
          } else {
            if (!wildcard && (character == '%' || character == '_')) {
              builder.append('\\');
            }
            builder.appendCodePoint(character);
          }
        });
    return builder.toString();
  }

  public static Pattern compileJdbcPattern(String pattern) {
    return compileJdbcPattern(pattern, false);
  }

  public static Pattern compileJdbcPattern(String pattern, boolean filterUnchangedEscapes) {
    return compileJdbcPattern(pattern, filterUnchangedEscapes, true);
  }

  public static Pattern compileJdbcPattern(
      String pattern, boolean filterUnchangedEscapes, boolean widenQuotes) {
    if (pattern == null
        || (pattern.indexOf('\\') < 0 && (!widenQuotes || pattern.indexOf('\'') < 0))
        || (!filterUnchangedEscapes && pattern.equals(jdbcPatternToServer(pattern, widenQuotes)))) {
      return null;
    }
    StringBuilder regex = new StringBuilder();
    StringBuilder literal = new StringBuilder();
    scanJdbcPattern(
        pattern,
        (character, wildcard) -> {
          if (wildcard) {
            if (literal.length() > 0) {
              regex.append(Pattern.quote(literal.toString()));
              literal.setLength(0);
            }
            int length = regex.length();
            boolean followsPercent =
                length > 1 && regex.charAt(length - 2) == '.' && regex.charAt(length - 1) == '*';
            if (character != '%' || !followsPercent) {
              regex.append(character == '%' ? ".*" : ".");
            }
          } else {
            literal.appendCodePoint(character);
          }
        });
    if (literal.length() > 0) {
      regex.append(Pattern.quote(literal.toString()));
    }
    return Pattern.compile(
        regex.toString(), Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE | Pattern.DOTALL);
  }

  private static void scanJdbcPattern(String pattern, JdbcPatternConsumer consumer) {
    for (int index = 0; index < pattern.length(); ) {
      int character = pattern.codePointAt(index);
      index += Character.charCount(character);
      if (character == '\\' && index < pattern.length()) {
        int next = pattern.codePointAt(index);
        if (next == '_' || next == '%' || next == '\\') {
          consumer.accept(next, false);
          index += Character.charCount(next);
          continue;
        }
      }
      consumer.accept(character, character == '%' || character == '_');
    }
  }

  @FunctionalInterface
  private interface JdbcPatternConsumer {
    void accept(int character, boolean wildcard);
  }
}
