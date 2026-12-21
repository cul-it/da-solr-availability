package edu.cornell.library.integration.availability;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

public class AvailabilityUtils {

  /**
   * Attempts to set the maximum query execution time for the database connection to the value of seconds.
   * This is meant to work with MariaDB only, and will apply to all SELECT, INSERT, UPDATE, and DELETE
   * queries but not stored procedures. Returns true of the server confirms the correct value. Returns
   * false if the database connection provided is not MariaDB.
   */
  public static boolean setGlobalQueryTimeLimitOnOpenConnection(Connection db, int seconds) throws SQLException {

    if ( ! db.getMetaData().getDatabaseProductVersion().contains("MariaDB")) {
      System.out.format("Setting the max_statement_time is only offered for MariaDB.\nWill not apply to %s: %s\n",
          db.getMetaData().getDatabaseProductName(), db.getMetaData().getDatabaseProductVersion());
      return false;
    }
    try( Statement stmt = db.createStatement()) {
      stmt.execute("SET SESSION max_statement_time=600");
      try (ResultSet rs = stmt.executeQuery("select @@SESSION.max_statement_time")) {
        rs.next();
        Long maxStatementTime = Math.round(rs.getDouble(1));
        System.out.format("Queries against the database %s are limited to %d seconds,\n",
            db.getCatalog(), maxStatementTime);
        return maxStatementTime.equals(Long.valueOf(seconds));
      }
    }
  }
}
