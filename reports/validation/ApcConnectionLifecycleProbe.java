import com.databricks.client.jdbc.Driver;
import com.databricks.jdbc.api.IDatabricksConnection;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Properties;

/** Validates APC SEA compound connection IDs without printing identifiers. */
public final class ApcConnectionLifecycleProbe {
  public static void main(String[] args) throws Exception {
    String host = System.getenv("DATABRICKS_HOST").replaceFirst("^https?://", "");
    String path = System.getenv("DATABRICKS_HTTP_PATH");
    String url =
        "jdbc:databricks://"
            + host
            + ":443/default;transportMode=http;ssl=1;AuthMech=3;httpPath="
            + path
            + ";TelemetryLogLevel=OFF;UseThriftClient=0";
    Properties properties = new Properties();
    properties.setProperty("UID", "token");
    properties.setProperty("PWD", System.getenv("DATABRICKS_TOKEN"));
    Class.forName("com.databricks.client.jdbc.Driver");

    Connection connection = DriverManager.getConnection(url, properties);
    try {
      String connectionId = ((IDatabricksConnection) connection).getConnectionId();
      String[] segments = connectionId.split("\\|", -1);
      boolean shapePass =
          segments.length == 4
              && "a".equals(segments[0])
              && !segments[1].isEmpty()
              && !segments[2].isEmpty()
              && !segments[3].isEmpty();
      boolean selectOne;
      try (Statement statement = connection.createStatement();
          ResultSet result = statement.executeQuery("SELECT 1")) {
        selectOne = result.next() && result.getInt(1) == 1 && !result.next();
      }

      System.out.printf(
          "connection_id_shape=%s select_one=%s%n",
          shapePass ? "pass" : "fail", selectOne ? "pass" : "fail");
      Driver.getInstance().closeConnection(url, properties, connectionId);
      System.out.println("close_by_id=pass");
    } finally {
      try {
        connection.close();
      } catch (Exception ignored) {
        // The session may already have been closed through Driver.closeConnection.
      }
    }
  }
}
