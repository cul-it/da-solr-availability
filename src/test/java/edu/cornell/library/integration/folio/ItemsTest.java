package edu.cornell.library.integration.folio;

import static org.junit.Assert.assertNull;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.Set;

import javax.naming.AuthenticationException;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

import edu.cornell.library.integration.db_test.DbBaseTest;
import edu.cornell.library.integration.folio.Holdings.HoldingSet;
import edu.cornell.library.integration.folio.Items.Item;
import edu.cornell.library.integration.folio.Items.ItemList;

public class ItemsTest extends DbBaseTest {

  static Connection testConnection = null;

  static Map<String,HoldingSet> examples;
  static Locations locations = null;
  static ReferenceData holdingsNoteTypes = null;
  static ReferenceData callNumberTypes = null;
  static ReferenceData materialTypes = null;
  static ReferenceData itemNoteTypes = null;
  static FolioClient testFolioClient = null;
  ObjectMapper mapper = new ObjectMapper();

  @BeforeClass
  public static void connect() throws SQLException, IOException, AuthenticationException {

    setup();
    testConnection = getConnection();
  
    testFolioClient = new StaticFolioClient();
    locations = new Locations(testFolioClient);
    Items.initialize(testFolioClient, locations);
    ServicePoints.initialize(testFolioClient);
    LoanTypes.initialize(testFolioClient);
    holdingsNoteTypes = new ReferenceData(testFolioClient, "/holdings-note-types", "name");
    callNumberTypes = new ReferenceData(testFolioClient, "/call-number-types", "name");
    materialTypes = new ReferenceData(testFolioClient, "/material-types", "name");
    itemNoteTypes = new ReferenceData(testFolioClient, "/item-note-types", "name");
  }

  @AfterClass
  public static void cleanUp() throws SQLException {
    if (testConnection != null) {
      testConnection.close();
    }
  }

  @Test
  public void requestCounts() throws SQLException, IOException, AuthenticationException {
    {
      HoldingSet hs = Holdings.retrieveHoldingsByInstanceHrid(testConnection, locations, holdingsNoteTypes, callNumberTypes, "13078819");
      ItemList il = Items.retrieveItemsForHoldings(testFolioClient, testConnection, "13078819", hs);
      Set<Item> items = il.getItems().values().iterator().next();
      assertEquals(1, items.size());
      Item i = items.iterator().next();
      assertNull(i.pages);
      assertEquals(1, i.holds);
      assertEquals(2, i.recalls);
    }

    {
      HoldingSet hs = Holdings.retrieveHoldingsByInstanceHrid(testConnection, locations, holdingsNoteTypes, callNumberTypes, "13096969");
      ItemList il = Items.retrieveItemsForHoldings(testFolioClient, testConnection, "13096969", hs);
      Set<Item> items = il.getItems().values().iterator().next();
      assertEquals(1, items.size());
      Item i = items.iterator().next();
      assertNull(i.pages);
      assertEquals(1, i.holds);
      assertNull(i.recalls);
    }

    {
      HoldingSet hs = Holdings.retrieveHoldingsByInstanceHrid(testConnection, locations, holdingsNoteTypes, callNumberTypes, "17138069");
      ItemList il = Items.retrieveItemsForHoldings(testFolioClient, testConnection, "17138069", hs);
      Set<Item> items = il.getItems().values().iterator().next();
      assertEquals(1, items.size());
      Item i = items.iterator().next();
      assertEquals(1, i.pages);
      assertNull(i.holds);
      assertNull(i.recalls);
    }

    {
      HoldingSet hs = Holdings.retrieveHoldingsByInstanceHrid(testConnection, locations, holdingsNoteTypes, callNumberTypes, "3041424");
      ItemList il = Items.retrieveItemsForHoldings(testFolioClient, testConnection, "3041424", hs);
      Set<Item> items = il.getItems().values().iterator().next();
      assertEquals(1, items.size());
      Item i = items.iterator().next();
      assertEquals(1, i.pages);
      assertNull(i.holds);
      assertEquals(2, i.recalls);
    }

    {
      HoldingSet hs = Holdings.retrieveHoldingsByInstanceHrid(testConnection, locations, holdingsNoteTypes, callNumberTypes, "5043174");
      ItemList il = Items.retrieveItemsForHoldings(testFolioClient, testConnection, "5043174", hs);
      Set<Item> items = il.getItems().values().iterator().next();
      assertEquals(1, items.size());
      Item i = items.iterator().next();
      assertNull(i.pages);
      assertNull(i.holds);
      assertEquals(1, i.recalls);
    }

    {
      HoldingSet hs = Holdings.retrieveHoldingsByInstanceHrid(testConnection, locations, holdingsNoteTypes, callNumberTypes, "7736602");
      ItemList il = Items.retrieveItemsForHoldings(testFolioClient, testConnection, "7736602", hs);
      Set<Item> items = il.getItems().values().iterator().next();
      assertEquals(1, items.size());
      Item i = items.iterator().next();
      assertNull(i.pages);
      assertNull(i.holds);
      assertEquals(6, i.recalls);
    }
  }

}
