package com.xgen.mongot.standalone.catalog;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.protobuf.ByteString;
import com.xgen.mongot.index.definition.AnalyzerBoundSearchIndexDefinition;
import com.xgen.mongot.index.definition.SearchIndexDefinition.MappingVersion;
import com.xgen.mongot.index.definition.SearchIndexDefinition.StandaloneReplayRequirement;
import com.xgen.mongot.index.definition.SearchIndexDefinitionGeneration;
import com.xgen.mongot.index.version.UserIndexVersion;
import com.xgen.mongot.standalone.grpc.CreateIndexRequest;
import com.xgen.mongot.standalone.grpc.DropIndexRequest;
import com.xgen.mongot.standalone.grpc.IndexType;
import com.xgen.mongot.standalone.grpc.UpdateIndexRequest;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.types.ObjectId;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class LocalIndexCatalogTest {
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  @Test
  public void createIndex_catalogVersion_matchesRequiredMappingFeatures() throws Exception {
    var dir = this.folder.getRoot().toPath();
    try (var catalog = new LocalIndexCatalog(dir)) {
      catalog.createIndex(
          createRequest(
              "plain",
              "{mappings:{fields:{title:{type:'string'},'unambiguous.path':{type:'string'}}}}"));
      var plain = BsonDocument.parse(Files.readString(dir.resolve("indexes.json")));
      assertThat(plain.getInt32("catalogVersion").getValue()).isEqualTo(4);
      assertThat(plain.toJson()).doesNotContain("typeSetSimilarity");
      assertThat(plain.toJson()).doesNotContain("mappingVersion");

      catalog.createIndex(
          createRequest(
              "vector",
              """
              {mappings:{dynamic:{typeSet:'v'}},
               typeSets:[{name:'v',types:[{type:'vector',similarity:'euclidean'}]}]}
              """));
      var upgraded = BsonDocument.parse(Files.readString(dir.resolve("indexes.json")));
      assertThat(upgraded.getInt32("catalogVersion").getValue()).isEqualTo(6);
    }
    try (var reopened = new LocalIndexCatalog(dir)) {
      assertThat(reopened.definitions()).hasSize(2);
    }
  }

  @Test
  public void createIndex_numericReplayRules_requireCompatibleCatalogReader() throws Exception {
    var dir = this.folder.getRoot().toPath();
    try (var catalog = new LocalIndexCatalog(dir)) {
      catalog.createIndex(
          createRequest(
              "replayed",
              """
              {mappings:{fields:{a:{type:'document',fields:{b:{type:'numberFacet'}}}},
                exactDoubleFacetPaths:[{path:'a.b'}]}}
              """));
      var disk = BsonDocument.parse(Files.readString(dir.resolve("indexes.json")));
      assertThat(disk.getInt32("catalogVersion").getValue()).isEqualTo(8);
    }
    try (var reopened = new LocalIndexCatalog(dir)) {
      assertThat(reopened.definitions()).hasSize(1);
    }
  }

  @Test
  public void createIndex_staticBsonVectorOnly_usesVersionFiveCatalog() throws Exception {
    var dir = this.folder.getRoot().toPath();
    try (var catalog = new LocalIndexCatalog(dir)) {
      catalog.createIndex(
          createRequest(
              "bson-only",
              """
              {mappings:{dynamic:false,fields:{
                v:{type:'vector',numDimensions:2,similarity:'euclidean',bsonVectorOnly:true}}}}
              """));
      var disk = BsonDocument.parse(Files.readString(dir.resolve("indexes.json")));
      assertThat(disk.getInt32("catalogVersion").getValue()).isEqualTo(5);
    }
    try (var catalog = new LocalIndexCatalog(dir)) {
      assertThat(catalog.definitions()).hasSize(1);
    }
  }

  private static CreateIndexRequest createRequest(String name, String json) {
    return CreateIndexRequest.newBuilder()
        .setType(IndexType.INDEX_TYPE_SEARCH)
        .setName(name)
        .setDefinitionBson(
            ByteString.copyFrom(StandaloneDefinitionValidator.encode(BsonDocument.parse(json))))
        .build();
  }

  @Test
  public void planUpdate_olderScoringGeneration_preservedUntilRebuild() throws Exception {
    var dir = this.folder.getRoot().toPath();
    String schema =
        """
        {mappings:{dynamic:false,fields:{title:{type:'document',dynamic:{typeSet:'s'}}%s}},
         typeSets:[{name:'s',types:[{type:'string',similarity:{type:'boolean'}}]}]}
        """;
    String id;
    try (var catalog = new LocalIndexCatalog(dir)) {
      id = catalog.createIndex(createRequest("older", schema.formatted(""))).getIndexId();
    }
    var catalogFile = dir.resolve("indexes.json");
    // Older catalogs predate schema and initialization records and the scoring generation flag.
    var entries = BsonDocument.parse(Files.readString(catalogFile)).getArray("entries");
    entries.get(0).asDocument().remove("mappingVersion");
    Files.writeString(catalogFile, new BsonDocument("indexes", entries).toJson());
    var update =
        UpdateIndexRequest.newBuilder()
            .setIndexId(id)
            .setExpectedRevision(1)
            .setDefinitionBson(
                createRequest("older", schema.formatted(",extra:{type:'number'}"))
                    .getDefinitionBson());
    try (var catalog = new LocalIndexCatalog(dir)) {
      var preserve = catalog.planUpdate(update.build());
      var rebuild =
          catalog.planUpdate(
              update
                  .setUpdateMode(
                      com.xgen.mongot.standalone.grpc.IndexUpdateMode
                          .INDEX_UPDATE_MODE_REBUILD_EMPTY)
                  .build());
      assertThat(preserve.compatibility().kind())
          .isEqualTo(IndexUpdateCompatibility.Kind.PRESERVE_CONTENT);
      assertThat(preserve.candidate().asSearchDefinition().getMappingVersion())
          .isEqualTo(MappingVersion.LEGACY);
      assertThat(rebuild.candidate().asSearchDefinition().getMappingVersion())
          .isEqualTo(MappingVersion.BSON_PATHS);
    }
  }

  @Test
  public void createIndex_aliasedAndDynamicMappings_keepCatalogsReadableByTheRelease()
      throws Exception {
    String strings =
        "{mappings:{fields:{'a.b':{type:'string'},a:{type:'document',fields:{b:{type:'string'}}},"
            + "n:{type:'number'}}}}";
    String numbers =
        "{mappings:{fields:{'a.b':{type:'number',representation:'int64'},"
            + "a:{type:'document',fields:{b:{type:'number',representation:'int64'}}}}}}";
    String join =
        "{mappings:{emptyIntegerJoinPaths:['a.b'],"
            + "fields:{'a.b':{type:'number',numericComparison:'bson'}}}}";

    assertThat(catalogVersionAfterCreating("strings", strings)).isEqualTo(6);
    assertThat(catalogVersionAfterCreating("numbers", numbers)).isEqualTo(6);
    assertThat(catalogVersionAfterCreating("join", join)).isEqualTo(6);
    assertThat(catalogVersionAfterCreating("dynamic", "{mappings:{dynamic:true}}")).isEqualTo(4);
  }

  @Test
  public void createIndex_standaloneReplaySelections_requireVersionNine() throws Exception {
    var sort =
        "{mappings:{fields:{n:{type:'number'}}},sort:{n:1},indexSortSourcePaths:{n:[['n']]}}";
    var scope =
        "{mappings:{fields:{'r.a':{type:'embeddedDocuments',storedSource:true},"
            + "r:{type:'document',fields:{a:{type:'embeddedDocuments'}}}},"
            + "returnScopeSourcePaths:[['r.a']]}}";
    var numericAndSort =
        "{mappings:{fields:{'a.b':{type:'number'}},roundedDoublePaths:[{path:'a.b'}]},"
            + "sort:{'a.b':1},indexSortSourcePaths:{'a.b':[['a.b']]}}";

    assertThat(catalogVersionAfterCreating("sort-source", sort)).isEqualTo(9);
    assertThat(catalogVersionAfterCreating("return-source", scope)).isEqualTo(9);
    assertThat(catalogVersionAfterCreating("numeric-and-sort", numericAndSort)).isEqualTo(9);
  }

  @Test
  public void catalogVersion_usesMarkedSourceUntilLastReferenceIsRemoved() throws Exception {
    var root = this.folder.getRoot().toPath();
    String marked =
        "{mappings:{fields:{n:{type:'number'}}},sort:{n:1},indexSortSourcePaths:{n:[['n']]}}";
    String plain = "{mappings:{fields:{n:{type:'number'}}},sort:{n:1}}";
    String extended = "{mappings:{fields:{n:{type:'number'},extra:{type:'boolean'}}},sort:{n:1}}";
    String id;
    try (var catalog = new LocalIndexCatalog(root)) {
      id = catalog.createIndex(createRequest("index", marked)).getIndexId();
      // A full export may omit a demonstrably redundant selection.
      assertThat(catalog.createIndex(createRequest("index", plain)).getIndexId()).isEqualTo(id);
      var initial = catalog.getDefinition(id).asSearchDefinition();
      var source =
          new SearchIndexDefinitionGeneration(
              AnalyzerBoundSearchIndexDefinition.create(initial, List.of()),
              initial.newGeneration(new UserIndexVersion(1)));
      catalog.bindInitialization(source);
      catalog.completeInitialization(
          catalog.initialization(source.getGenerationId()).orElseThrow());
      catalog.removeInitialization(catalog.initialization(source.getGenerationId()).orElseThrow());
      var request = UpdateIndexRequest.newBuilder().setIndexId(id).setExpectedRevision(1);
      assertThat(
              catalog
                  .planUpdate(
                      request
                          .setDefinitionBson(createRequest("index", plain).getDefinitionBson())
                          .build())
                  .compatibility()
                  .kind())
          .isEqualTo(IndexUpdateCompatibility.Kind.NO_CHANGE);
      var plan =
          catalog.planUpdate(
              request
                  .setDefinitionBson(createRequest("index", extended).getDefinitionBson())
                  .build());
      assertThat(plan.compatibility().kind())
          .isEqualTo(IndexUpdateCompatibility.Kind.PRESERVE_CONTENT);
      var next = plan.candidate().asSearchDefinition();
      assertThat(next.getStandaloneReplayRequirement()).isEqualTo(StandaloneReplayRequirement.NONE);
      var target =
          new SearchIndexDefinitionGeneration(
              AnalyzerBoundSearchIndexDefinition.create(next, List.of()),
              next.newGeneration(new UserIndexVersion(2)));
      catalog.acceptMigration(
          new IndexMigration(source, target, IndexMigration.State.ACCEPTED, ""));
    }
    assertThat(catalogVersion(root)).isEqualTo(9);
    try (var reopened = new LocalIndexCatalog(root)) {
      var pending = reopened.migration(id).orElseThrow();
      assertThat(
              pending
                  .source()
                  .getIndexDefinition()
                  .asSearchDefinition()
                  .getStandaloneReplayRequirement())
          .isEqualTo(StandaloneReplayRequirement.SOURCE_PATHS);
      reopened.dropIndex(
          DropIndexRequest.newBuilder().setIndexId(id).setExpectedRevision(2).build());
      assertThat(catalogVersion(root)).isEqualTo(9);
      reopened.removeCancelledMigration(id);
    }
    assertThat(catalogVersion(root)).isEqualTo(4);
  }

  private static int catalogVersion(Path root) throws IOException {
    return BsonDocument.parse(Files.readString(root.resolve("indexes.json")))
        .getInt32("catalogVersion")
        .getValue();
  }

  @Test
  public void createIndex_numericReplayMetadata_requiresVersionEight() throws Exception {
    String rounded =
        "{mappings:{emptyIntegerJoinPaths:['a.b'],roundedDoublePaths:[{path:'a.b'}],"
            + "fields:{'a.b':{type:'number',numericComparison:'bson'}}}}";
    String comparison =
        "{mappings:{fields:{'a.b':[{type:'number'},{type:'numberFacet',facetComparison:'bson'}]}}}";
    String nestedComparison =
        "{mappings:{fields:{a:{type:'document',fields:{b:{type:'numberFacet',"
            + "facetComparison:'mapped'}}}}}}";
    String empty =
        "{mappings:{fields:{'a.b':{type:'numberFacet'}},emptyNumericPaths:[{path:'a.b'}]}}";
    String columns =
        "{mappings:{fields:{a:{type:'document',fields:{b:{type:'numberFacet'}}}},"
            + "multiColumnFacetPaths:[{path:'a.b'}]}}";

    assertThat(catalogVersionAfterCreating("rounded", rounded)).isEqualTo(8);
    assertThat(catalogVersionAfterCreating("comparison", comparison)).isEqualTo(8);
    assertThat(catalogVersionAfterCreating("nested-comparison", nestedComparison)).isEqualTo(8);
    assertThat(catalogVersionAfterCreating("empty", empty)).isEqualTo(8);
    assertThat(catalogVersionAfterCreating("columns", columns)).isEqualTo(8);
  }

  @Test
  public void createIndex_enrolledSearchSchemaExamples_matchStandaloneValidity() throws Exception {
    var examples =
        BsonArray.parse(
                Files.readString(
                    Path.of("packages/search-index-schema/test/index-definitions.json")))
            .stream()
            .map(BsonValue::asDocument)
            .filter(example -> example.getString("indexType").getValue().equals("search"))
            .filter(example -> example.containsKey("standaloneValid"))
            .toList();
    var mismatches = new ArrayList<String>();

    for (var example : examples) {
      if (acceptsSearchDefinition(example.getDocument("definition"))
          != example.getBoolean("standaloneValid").getValue()) {
        mismatches.add(example.getString("name").getValue());
      }
    }

    var enrolled = examples.stream().map(example -> example.getString("name").getValue()).toList();
    assertThat(enrolled)
        .containsAtLeast(
            "sparse highlight replay accepts the complete standalone export",
            "empty modern number remains readable on a frozen legacy facet",
            "static exported alias with numeric read semantics",
            "synonyms backed by an Atlas collection",
            "native sort without the sortedIndex schema flag",
            "native sort with the sortedIndex schema flag");
    assertThat(enrolled).doesNotContain("schema-only sort field shape on a dynamic mapping");
    assertThat(mismatches).isEmpty();
  }

  private boolean acceptsSearchDefinition(BsonDocument definition) throws Exception {
    try (var catalog = new LocalIndexCatalog(this.folder.newFolder().toPath())) {
      catalog.createIndex(
          CreateIndexRequest.newBuilder()
              .setType(IndexType.INDEX_TYPE_SEARCH)
              .setName("example")
              .setDefinitionBson(
                  ByteString.copyFrom(StandaloneDefinitionValidator.encode(definition)))
              .build());
      return true;
    } catch (IllegalArgumentException e) {
      // The RPC dispatcher reports this exception as INVALID_ARGUMENT.
      return false;
    } catch (StatusRuntimeException e) {
      assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      return false;
    }
  }

  private int catalogVersionAfterCreating(String name, String definition) throws Exception {
    var dir = this.folder.newFolder(name).toPath();
    try (var catalog = new LocalIndexCatalog(dir)) {
      catalog.createIndex(createRequest(name, definition));
    }
    try (var reopened = new LocalIndexCatalog(dir)) {
      assertThat(reopened.definitions()).hasSize(1);
    }
    return BsonDocument.parse(Files.readString(dir.resolve("indexes.json")))
        .getInt32("catalogVersion")
        .getValue();
  }

  @Test
  public void createIndex_moreThan64Indexes_persistsAcrossRestart() throws Exception {
    var directory = this.folder.getRoot().toPath();
    var definition =
        ByteString.copyFrom(
            StandaloneDefinitionValidator.encode(BsonDocument.parse("{mappings:{dynamic:true}}")));
    var request =
        CreateIndexRequest.newBuilder()
            .setName("index-65")
            .setType(IndexType.INDEX_TYPE_SEARCH)
            .setDefinitionBson(definition)
            .build();
    String id;
    try (var catalog = new LocalIndexCatalog(directory)) {
      IntStream.rangeClosed(1, 64)
          .forEach(i -> catalog.createIndex(request.toBuilder().setName("index-" + i).build()));

      id = catalog.createIndex(request).getIndexId();
    }

    try (var reopened = new LocalIndexCatalog(directory)) {
      assertThat(reopened.definitions()).hasSize(65);
      assertThat(reopened.getIndex(id).getName()).isEqualTo("index-65");
    }
  }

  @Test
  public void reopen_preservesDefinitionsAndRevisionsWithoutContent() throws Exception {
    String id;
    var definition =
        ByteString.copyFrom(
            StandaloneDefinitionValidator.encode(BsonDocument.parse("{mappings:{dynamic:true}}")));
    var request =
        CreateIndexRequest.newBuilder()
            .setName("text")
            .setType(IndexType.INDEX_TYPE_SEARCH)
            .setDefinitionBson(definition)
            .build();
    try (var catalog = new LocalIndexCatalog(this.folder.getRoot().toPath())) {
      id = catalog.createIndex(request).getIndexId();
      assertThat(catalog.createIndex(request).getIndexId()).isEqualTo(id);
      catalog.updateIndex(
          UpdateIndexRequest.newBuilder()
              .setUpdateMode(
                  com.xgen.mongot.standalone.grpc.IndexUpdateMode.INDEX_UPDATE_MODE_REBUILD_EMPTY)
              .setIndexId(id)
              .setExpectedRevision(1)
              .setDefinitionBson(definition)
              .build());
    }
    try (var catalog = new LocalIndexCatalog(this.folder.getRoot().toPath())) {
      assertThat(catalog.getIndex(id).getDesiredRevision()).isEqualTo(2);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          catalog.dropIndex(
                              DropIndexRequest.newBuilder()
                                  .setIndexId(id)
                                  .setExpectedRevision(1)
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.ABORTED);
      catalog.dropIndex(
          DropIndexRequest.newBuilder().setIndexId(id).setExpectedRevision(2).build());
    }
    try (var catalog = new LocalIndexCatalog(this.folder.getRoot().toPath())) {
      assertThat(catalog.definitions()).isEmpty();
      assertThat(catalog.createIndex(request).getIndexId()).isNotEqualTo(id);
    }
  }

  @Test
  public void legacyDirectory_failsWithoutChangingDataOrLeakingLock() throws Exception {
    var directory = this.folder.getRoot().toPath();
    var legacy = directory.resolve("standalone.sqlite");
    Files.writeString(legacy, "legacy data");
    assertThrows(IOException.class, () -> new LocalIndexCatalog(directory));
    assertThat(Files.readString(legacy)).isEqualTo("legacy data");
    assertThrows(IOException.class, () -> new LocalIndexCatalog(directory));
  }

  @Test
  public void reopen_droppedIndex_retainsSourceOwnership() throws Exception {
    var directory = this.folder.getRoot().toPath();
    String id;
    try (var catalog = new LocalIndexCatalog(directory)) {
      id =
          catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("owned")
                      .setType(IndexType.INDEX_TYPE_SEARCH)
                      .setDefinitionBson(
                          ByteString.copyFrom(
                              StandaloneDefinitionValidator.encode(
                                  BsonDocument.parse("{mappings:{dynamic:true}}"))))
                      .build())
              .getIndexId();
      catalog.dropIndex(
          DropIndexRequest.newBuilder().setIndexId(id).setExpectedRevision(1).build());
    }

    try (var reopened = new LocalIndexCatalog(directory)) {
      assertThat(reopened.definitions()).isEmpty();
      assertThat(reopened.owns(new ObjectId(id))).isTrue();
    }
  }

  @Test
  public void reopen_missingOwnershipAfterCoexistence_refusesToReclassifyIndexes()
      throws Exception {
    var directory = this.folder.getRoot().toPath();
    Files.writeString(directory.resolve("coexistence.json"), "{\"version\":1}");

    assertThrows(IOException.class, () -> new LocalIndexCatalog(directory));

    assertThat(Files.exists(directory.resolve("standalone-owned-ids.json"))).isFalse();
    assertThrows(IOException.class, () -> new LocalIndexCatalog(directory));
  }

  @Test
  public void reopen_conflictingOwnershipAfterCoexistence_preservesMetadataForRepair()
      throws Exception {
    var directory = this.folder.getRoot().toPath();
    try (var catalog = new LocalIndexCatalog(directory)) {
      catalog.createIndex(
          CreateIndexRequest.newBuilder()
              .setName("owned")
              .setType(IndexType.INDEX_TYPE_SEARCH)
              .setDefinitionBson(
                  ByteString.copyFrom(
                      StandaloneDefinitionValidator.encode(
                          BsonDocument.parse("{mappings:{dynamic:true}}"))))
              .build());
    }
    Files.writeString(directory.resolve("coexistence.json"), "{\"version\":1}");
    Files.writeString(directory.resolve("standalone-owned-ids.json"), "{\"ids\":[]}");

    assertThrows(IOException.class, () -> new LocalIndexCatalog(directory));

    assertThat(Files.readString(directory.resolve("standalone-owned-ids.json")))
        .isEqualTo("{\"ids\":[]}");
  }
}
