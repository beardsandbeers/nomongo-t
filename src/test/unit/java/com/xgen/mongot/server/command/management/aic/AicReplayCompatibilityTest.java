package com.xgen.mongot.server.command.management.aic;

import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.COLLECTION_NAME;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.COLLECTION_UUID;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.DATABASE_NAME;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.INDEX_NAME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.xgen.mongot.catalogservice.AuthoritativeIndexCatalog;
import com.xgen.mongot.catalogservice.CatalogAccessGuard;
import com.xgen.mongot.catalogservice.schema.AuthoritativeIndexKey;
import com.xgen.mongot.catalogservice.schema.IndexEntry;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.config.IndexDefinitionConfig;
import com.xgen.mongot.server.command.management.definition.CreateSearchIndexesCommandDefinition;
import com.xgen.mongot.server.command.management.definition.UpdateSearchIndexCommandDefinition;
import com.xgen.mongot.server.command.management.definition.common.NamedSearchIndex;
import com.xgen.mongot.util.bson.parser.BsonDocumentParser;
import com.xgen.mongot.util.mongodb.Errors;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import java.util.List;
import java.util.Optional;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.types.ObjectId;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/** The authoritative catalog has no standalone version check to protect older readers. */
@RunWith(Parameterized.class)
public class AicReplayCompatibilityTest {
  @Parameterized.Parameters(name = "{0}")
  public static List<String> definitions() {
    return List.of(
        "{mappings:{fields:{'a.b':{type:'numberFacet',facetComparison:'bson'}}}}",
        "{mappings:{fields:{a:{type:'document',fields:{b:{type:'numberFacet',"
            + "facetComparison:'mapped'}}}}}}",
        "{mappings:{fields:{'a.b':{type:'numberFacet'}},emptyNumericPaths:[{path:'a.b'}]}}",
        "{mappings:{fields:{'a.b':{type:'number'}},multiColumnFacetPaths:[{path:'a.b'}]}}",
        "{mappings:{fields:{'a.b':{type:'number'}},roundedDoublePaths:[{path:'a.b'}]}}",
        "{mappings:{fields:{'a.b':{type:'number'}},exactDoubleFacetPaths:[{path:'a.b'}]}}",
        "{mappings:{fields:{n:{type:'number'}}},sort:{n:1},indexSortSourcePaths:{n:[['n']]}}",
        "{mappings:{fields:{'r.a':{type:'embeddedDocuments',storedSource:true},"
            + "r:{type:'document',fields:{a:{type:'embeddedDocuments'}}}},"
            + "returnScopeSourcePaths:[['r.a']]}}");
  }

  @Parameterized.Parameter public String definition;

  @Test
  public void create_standaloneReplayOption_rejectsBeforePublication() throws Exception {
    var catalog = mock(AuthoritativeIndexCatalog.class);
    var request =
        new BsonDocument("name", new BsonString(INDEX_NAME))
            .append("type", new BsonString("search"))
            .append("definition", BsonDocument.parse(this.definition));
    NamedSearchIndex index;
    try (var parser = BsonDocumentParser.fromRoot(request).build()) {
      index = NamedSearchIndex.fromBson(parser);
    }
    var command =
        new AicCreateSearchIndexesCommand(
            catalog,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            new CreateSearchIndexesCommandDefinition(COLLECTION_NAME, List.of(index)),
            IndexDefinitionConfig.getDefault());

    var response = command.run();

    assertRejected(response);
    verify(catalog, never()).createIndex(any(), any(), any());
  }

  @Test
  public void update_standaloneReplayOption_rejectsBeforePublication() throws Exception {
    var catalog = mock(AuthoritativeIndexCatalog.class);
    var existing =
        SearchIndexDefinitionBuilder.builder()
            .database(DATABASE_NAME)
            .collectionUuid(COLLECTION_UUID)
            .lastObservedCollectionName(COLLECTION_NAME)
            .indexId(new ObjectId())
            .name(INDEX_NAME)
            .dynamicMapping()
            .definitionVersion(1L)
            .build();
    var entry =
        IndexEntry.create(
            new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME), existing, 1, Optional.empty());
    when(catalog.listIndexes(COLLECTION_UUID)).thenReturn(List.of(entry));
    var update =
        new UpdateSearchIndexCommandDefinition(
            COLLECTION_NAME,
            Optional.of(existing.getIndexId()),
            Optional.empty(),
            Optional.of(IndexDefinition.Type.SEARCH),
            BsonDocument.parse(this.definition));
    var command =
        new AicUpdateSearchIndexCommand(
            catalog,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            update,
            IndexDefinitionConfig.getDefault());

    var response = command.run();

    assertRejected(response);
    verify(catalog, never()).updateIndex(any(), any(), any());
  }

  private static void assertRejected(BsonDocument response) {
    assertEquals(response.toString(), 0, response.getInt32("ok").getValue());
    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertEquals(Errors.BAD_VALUE.name, response.getString("codeName").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("require a standalone catalog"));
  }
}
