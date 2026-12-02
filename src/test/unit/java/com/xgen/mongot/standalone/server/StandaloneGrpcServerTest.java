package com.xgen.mongot.standalone.server;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static org.junit.Assert.assertThrows;

import com.google.errorprone.annotations.Var;
import com.google.protobuf.ByteString;
import com.xgen.mongot.catalog.IndexCatalog;
import com.xgen.mongot.config.backup.JournalEntryIdentity;
import com.xgen.mongot.config.manager.DefaultConfigManager;
import com.xgen.mongot.config.manager.QuarantinedIndex;
import com.xgen.mongot.cursor.CursorQuery;
import com.xgen.mongot.cursor.batch.QueryCursorOptions;
import com.xgen.mongot.cursor.serialization.MongotCursorBatch;
import com.xgen.mongot.featureflag.Feature;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagConfig;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags;
import com.xgen.mongot.index.BatchProducer;
import com.xgen.mongot.index.IndexMetricValuesSupplier;
import com.xgen.mongot.index.SearchIndexReader;
import com.xgen.mongot.index.SearchIndexReader.QuerySnapshot;
import com.xgen.mongot.index.SearchIndexReader.SearchProducerAndMetaResults;
import com.xgen.mongot.index.Variables;
import com.xgen.mongot.index.definition.IndexDefinitionGeneration;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.vector.Similarity;
import com.xgen.mongot.index.query.QueryExecutionContext;
import com.xgen.mongot.index.query.QueryOptimizationFlags;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.version.Generation;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.server.command.search.GetMoreCommand;
import com.xgen.mongot.standalone.catalog.StandaloneDefinitionValidator;
import com.xgen.mongot.standalone.coexistence.NativeCursorManager;
import com.xgen.mongot.standalone.config.StandaloneConfig;
import com.xgen.mongot.standalone.grpc.CatalogServiceGrpc;
import com.xgen.mongot.standalone.grpc.CreateIndexRequest;
import com.xgen.mongot.standalone.grpc.DeleteByQueryRequest;
import com.xgen.mongot.standalone.grpc.DeleteRequest;
import com.xgen.mongot.standalone.grpc.DocumentServiceGrpc;
import com.xgen.mongot.standalone.grpc.DocumentWriteConcern;
import com.xgen.mongot.standalone.grpc.DropIndexRequest;
import com.xgen.mongot.standalone.grpc.ExplainVerbosity;
import com.xgen.mongot.standalone.grpc.GetIndexFieldStatsRequest;
import com.xgen.mongot.standalone.grpc.GetIndexMappingsRequest;
import com.xgen.mongot.standalone.grpc.GetIndexMappingsResponse;
import com.xgen.mongot.standalone.grpc.GetIndexRequest;
import com.xgen.mongot.standalone.grpc.GetIndexStatsRequest;
import com.xgen.mongot.standalone.grpc.GetMoreRequest;
import com.xgen.mongot.standalone.grpc.IndexDescription;
import com.xgen.mongot.standalone.grpc.IndexFieldStatsResponse;
import com.xgen.mongot.standalone.grpc.IndexStats;
import com.xgen.mongot.standalone.grpc.IndexType;
import com.xgen.mongot.standalone.grpc.IndexUpdateMode;
import com.xgen.mongot.standalone.grpc.KillCursorRequest;
import com.xgen.mongot.standalone.grpc.ListIndexesRequest;
import com.xgen.mongot.standalone.grpc.QueryRequest;
import com.xgen.mongot.standalone.grpc.QueryResponse;
import com.xgen.mongot.standalone.grpc.QueryServiceGrpc;
import com.xgen.mongot.standalone.grpc.SearchMetaRequest;
import com.xgen.mongot.standalone.grpc.StatsCollectionState;
import com.xgen.mongot.standalone.grpc.UpdateIndexRequest;
import com.xgen.mongot.standalone.grpc.UpsertRequest;
import com.xgen.mongot.standalone.runtime.StandaloneRuntime;
import com.xgen.mongot.util.Bytes;
import com.xgen.mongot.util.bson.BsonArrayBuilder;
import com.xgen.mongot.util.bson.BsonVectorParser;
import com.xgen.mongot.util.bson.FloatVector;
import com.xgen.mongot.util.bson.Vector;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyChannelBuilder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.apache.lucene.search.IndexSearcher;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.RawBsonDocument;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

public class StandaloneGrpcServerTest {
  // Spill ownership is process-wide, including across methods in this test JVM.
  @org.junit.ClassRule public static final TemporaryFolder streamScratch = new TemporaryFolder();
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  private static void awaitFieldTypeMetrics(
      IndexMetricValuesSupplier supplier, Map<FieldName.TypeField, Double> expected)
      throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (!supplier.getNumFieldsPerDatatype().equals(expected) && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertThat(supplier.getNumFieldsPerDatatype()).isEqualTo(expected);
  }

  @Test
  public void mappingUpdate_delayedPublication_preservesNewGenerationCursorAndStatisticsPages()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delayed-publication", "{mappings:{fields:{title:{type:'string'}}}}");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setBatchSize(1)
              .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
              .build();
      var oldCursor = f.queries.search(request);

      var accepted =
          f.catalog.updateIndex(
              UpdateIndexRequest.newBuilder()
                  .setIndexId(id)
                  .setExpectedRevision(1)
                  .setUpdateMode(
                      com.xgen.mongot.standalone.grpc.IndexUpdateMode
                          .INDEX_UPDATE_MODE_REBUILD_EMPTY)
                  .setDefinitionBson(
                      bson("{mappings:{fields:{title:{type:'string'},category:{type:'token'}}}}"))
                  .build());
      var ready = f.ready(id, 2);
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");
      var currentCursor = f.queries.search(request);
      var fields = f.fieldStats(id, 1);
      String retired = oldCursor.getGenerationId();

      assertThat(retired).isEqualTo(oldCursor.getGenerationId());
      assertThat(accepted.getGenerationId()).isEqualTo(retired);
      assertThat(fields.getNextPageToken()).isNotEmpty();
      f.server.generationRetired(retired);

      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.queries.getMore(
                              GetMoreRequest.newBuilder()
                                  .setCursorId(oldCursor.getCursorId())
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
      var more =
          f.queries.getMore(
              GetMoreRequest.newBuilder().setCursorId(currentCursor.getCursorId()).build());
      assertThat(more.getGenerationId()).isEqualTo(ready.getGenerationId());
      assertThat(new RawBsonDocument(more.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
      assertThat(
              f.catalog
                  .getIndexFieldStats(
                      GetIndexFieldStatsRequest.newBuilder()
                          .setIndexId(id)
                          .setPageSize(1)
                          .setPageToken(fields.getNextPageToken())
                          .build())
                  .getIndexStats()
                  .getSnapshotId())
          .isEqualTo(fields.getIndexStats().getSnapshotId());
    }
  }

  @Test
  public void mappingUpdate_inPlace_keepsWriterFilesCursorsAndPublishesNewAnalyzer()
      throws Exception {
    String id;
    String physical;
    Path root = data();
    try (var f = new Fixture(root)) {
      id = f.create("in-place", "{numPartitions:2,mappings:{fields:{title:{type:'string'}}}}");
      physical = f.ready(id, 1).getGenerationId();
      f.upsert(id, "{_id:'a',title:'coffee',label:'CAPS Word'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");
      var cursor =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(1)
                  .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
                  .build());
      assertThat(f.stats(id).getActiveRevision()).isEqualTo(1);
      var generation =
          f.runtime.liveIndexes().getIndexById(new org.bson.types.ObjectId(id)).orElseThrow();
      try (var pin = f.runtime.ingestion().acquireQueryLease(generation.getGenerationId());
          var direct = f.runtime.reads().acquire(id, physical)) {
        var originalReader = direct.reader();
        var writer = pin.index().getWriter();
        var updated =
            f.catalog.updateIndex(
                UpdateIndexRequest.newBuilder()
                    .setIndexId(id)
                    .setExpectedRevision(1)
                    .setDefinitionBson(
                        bson(
                            "{numPartitions:2,mappings:{fields:{title:{type:'string'},"
                                + "label:{type:'string',analyzer:'lucene.keyword'},"
                                + "tag:{type:'token',normalizer:'lowercase'}}}}"))
                    .build());

        assertThat(updated.getLifecycleState()).isEqualTo("READY");
        assertThat(updated.getGenerationId()).isEqualTo(physical);
        assertThat(updated.getActiveRevision()).isEqualTo(2);
        assertThat(pin.index().getWriter()).isSameInstanceAs(writer);
        assertThat(pin.retired()).isFalse();
        assertThat(direct.retired()).isFalse();
        assertThat(direct.definition().getDefinitionVersion()).hasValue(1L);
        assertThat(direct.reader()).isSameInstanceAs(originalReader);
        try (var current = f.runtime.reads().acquire(id, physical)) {
          assertThat(current.definition().getDefinitionVersion()).hasValue(2L);
          assertThat(current.reader()).isNotSameInstanceAs(originalReader);
        }
        try (var oldSnapshot = f.runtime.acquireQuerySnapshot(direct, false)) {
          assertThrows(
              com.xgen.mongot.index.query.InvalidQueryException.class,
              () -> oldSnapshot.joinFields(com.xgen.mongot.util.FieldPath.parse("tag")));
        }

        assertThat(f.query(id, "{text:{path:'label',query:'CAPS Word'}}").getArray("results"))
            .isEmpty();
        f.upsert(id, "{_id:'c',title:'coffee',label:'CAPS Word',tag:'UPPER'}");
        assertThat(f.query(id, "{text:{path:'label',query:'CAPS Word'}}").getArray("results"))
            .hasSize(1);
        assertThat(f.query(id, "{equals:{path:'tag',value:'upper'}}").getArray("results"))
            .hasSize(1);
        assertThat(
                new RawBsonDocument(
                        f.queries
                            .getMore(
                                GetMoreRequest.newBuilder()
                                    .setCursorId(cursor.getCursorId())
                                    .build())
                            .getBatchBson()
                            .toByteArray())
                    .getArray("results"))
            .hasSize(1);
        assertThat(
                f.catalog
                    .getIndexStats(GetIndexStatsRequest.newBuilder().setIndexId(id).build())
                    .getActiveRevision())
            .isEqualTo(2);
        assertThat(f.stats(id).getDocumentCount()).isEqualTo(3);
        try (var files = Files.list(root)) {
          assertThat(
                  files.filter(path -> path.getFileName().toString().startsWith(id + "_")).toList())
              .hasSize(1);
        }
        assertThat(f.runtime.catalog().migrations()).isEmpty();
      }
    }
    try (var f = new Fixture(root)) {
      assertThat(f.ready(id, 2).getGenerationId()).isEqualTo(physical);
      assertThat(f.query(id, "{text:{path:'label',query:'CAPS Word'}}").getArray("results"))
          .hasSize(1);
      f.upsert(id, "{_id:'d',title:'coffee',label:'CAPS Word'}");
      assertThat(f.query(id, "{text:{path:'label',query:'CAPS Word'}}").getArray("results"))
          .hasSize(2);
    }
  }

  @Test
  public void mappingUpdate_customAnalyzerAndMulti_preservesSortedEmbeddedDataAndMatchesFreshIndex()
      throws Exception {
    String before =
        "{storedSource:true,sort:{rank:1},mappings:{fields:{"
            + "rank:{type:'number'},title:{type:'string'},"
            + "items:{type:'embeddedDocuments',fields:{name:{type:'string'}}}}}}";
    String after =
        "{storedSource:true,sort:{rank:1},analyzers:[{name:'exact',tokenizer:{type:'keyword'}}],"
            + "mappings:{fields:{rank:{type:'number'},title:{type:'string',"
            + "multi:{exact:{type:'string',analyzer:'exact'}}},"
            + "label:{type:'string',analyzer:'exact',similarity:{type:'boolean'}},"
            + "items:{type:'embeddedDocuments',fields:{name:{type:'string'}}}}}}";
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            FeatureFlags.withDefaults().enable(Feature.SORTED_INDEX).build(),
            DynamicFeatureFlagRegistry.communityDefault())) {
      String id = f.create("mutable-sorted", before);
      String fresh = f.create("fresh-sorted", after);
      String physical = f.ready(id, 1).getGenerationId();
      String old = "{_id:'a',rank:2,title:'Old',items:[{name:'retained'}]}";
      f.upsert(id, old);
      f.upsert(fresh, old);

      var updated =
          f.catalog.updateIndex(
              UpdateIndexRequest.newBuilder()
                  .setIndexId(id)
                  .setExpectedRevision(1)
                  .setDefinitionBson(bson(after))
                  .build());
      String added = "{_id:'b',rank:1,title:'CAPS Word',label:'CAPS Word',items:[{name:'added'}]}";
      f.upsert(id, added);
      f.upsert(fresh, added);

      assertThat(updated.getGenerationId()).isEqualTo(physical);
      String labelQuery = "{text:{path:'label',query:'CAPS Word'},returnStoredSource:true}";
      assertThat(f.query(id, labelQuery).getArray("results"))
          .isEqualTo(f.query(fresh, labelQuery).getArray("results"));
      assertThat(f.query(id, "{text:{path:'label',query:'CAPS'}}").getArray("results")).isEmpty();
      assertThat(
              f.query(id, "{text:{path:{value:'title',multi:'exact'},query:'CAPS Word'}}")
                  .getArray("results"))
          .hasSize(1);
      assertThat(
              f.query(
                      id,
                      "{embeddedDocument:{path:'items',operator:{"
                          + "text:{path:'items.name',query:'retained'}}}}")
                  .getArray("results"))
          .hasSize(1);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(2);
    }
  }

  @Test
  public void mappingUpdate_queryAnalyzer_refreshesFieldTypeMetricsWithoutRestart()
      throws Exception {
    var flags = DynamicFeatureFlagRegistry.communityDefault();
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            FeatureFlags.communityDefaults(),
            flags)) {
      String id = f.create("field-counts", "{mappings:{fields:{title:{type:'string'}}}}");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      // Populate the old-schema cache after visibility, rather than sampling the empty index.
      flags.updateDynamicFeatureFlags(
          List.of(enabledFlag(DynamicFeatureFlags.NUM_FIELDS_PER_DATATYPE_METRIC)));
      var generation =
          f.runtime.liveIndexes().getIndexById(new org.bson.types.ObjectId(id)).orElseThrow();
      try (var pin = f.runtime.ingestion().acquireQueryLease(generation.getGenerationId())) {
        var supplier = pin.index().getMetricsUpdater().getIndexMetricValuesSupplier();
        awaitFieldTypeMetrics(supplier, Map.of(FieldName.TypeField.STRING, 1.0));

        var updated =
            f.catalog.updateIndex(
                UpdateIndexRequest.newBuilder()
                    .setIndexId(id)
                    .setExpectedRevision(1)
                    .setDefinitionBson(
                        bson(
                            "{analyzers:[{name:'edge',tokenizer:{type:'edgeGram',"
                                + "minGram:2,maxGram:15}}],mappings:{fields:{"
                                + "title:{type:'string',searchAnalyzer:'edge'}}}}"))
                    .build());

        assertThat(updated.getGenerationId())
            .isEqualTo(generation.getGenerationId().uniqueString());
        assertThat(updated.getActiveRevision()).isEqualTo(2);
        awaitFieldTypeMetrics(supplier, Map.of(FieldName.TypeField.AUTOCOMPLETE, 1.0));
      }
    }
  }

  @Test
  public void vectorSearch_autoNumCandidatesDisabled_requiresExplicitCandidates() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = f.createVector();
      f.upsert(id, "{_id:'near',v:[1.0,0.0,0.0]}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(bson("{path:'v',queryVector:[1.0,0.0,0.0],limit:1}"))
              .build();

      var error = assertThrows(StatusRuntimeException.class, () -> f.queries.vectorSearch(request));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(error.getStatus().getDescription())
          .isEqualTo("numCandidates is required for approximate vector search");
      assertThat(f.hasOpenCursors(id)).isFalse();
      var response =
          f.queries.vectorSearch(
              request.toBuilder()
                  .setQueryBson(
                      bson("{path:'v',queryVector:[1.0,0.0,0.0],numCandidates:10,limit:1}"))
                  .build());
      assertThat(new RawBsonDocument(response.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
    }
  }

  @Test
  public void vectorSearch_autoNumCandidatesEnabled_acceptsOmittedCandidates() throws Exception {
    Similarity.load();
    var flags =
        FeatureFlags.withDefaults()
            .enable(Feature.INDEX_FEATURE_VERSION_FOUR)
            .enable(Feature.AUTO_NUM_CANDIDATES)
            .build();
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            flags,
            DynamicFeatureFlagRegistry.communityDefault())) {
      String id = f.createVector();
      f.upsert(id, "{_id:'near',v:[1.0,0.0,0.0]}");

      var response =
          f.queries.vectorSearch(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setQueryBson(bson("{path:'v',queryVector:[1.0,0.0,0.0],limit:1}"))
                  .build());

      assertThat(new RawBsonDocument(response.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_quarantinedExplicitTarget_reportsIncompatibility() throws Exception {
    try (var f = new Fixture(data())) {
      var manager = f.stopReconciliation();
      var id = new org.bson.types.ObjectId();
      var identity =
          new JournalEntryIdentity(
              id, "database", java.util.UUID.randomUUID(), "unreadable", Generation.FIRST);
      var quarantine =
          new QuarantinedIndex(
              identity,
              IndexDefinitionGeneration.Type.SEARCH,
              "Unsupported mapping",
              new BsonDocument());
      synchronized (manager) {
        manager.configState.incompatibleIndexes.addLiveIndex(quarantine);
      }
      assertThat(
              f.catalog
                  .getIndex(GetIndexRequest.newBuilder().setIndexId(id.toHexString()).build())
                  .getLifecycleState())
          .isEqualTo("QUARANTINED");
      var query = bson("{exists:{path:'title'},count:{type:'total'}}");
      var search =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.search(
                      QueryRequest.newBuilder()
                          .setIndexId(id.toHexString())
                          .setQueryBson(query)
                          .build()));

      var meta =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(
                      SearchMetaRequest.newBuilder()
                          .setTargetIndexId(id.toHexString())
                          .setQueryBson(query)
                          .build()));

      assertThat(search.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
      assertThat(meta.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
      assertThat(meta.getStatus().getDescription()).isEqualTo(search.getStatus().getDescription());
      synchronized (manager) {
        assertThat(manager.configState.readLeases.activeCount()).isEqualTo(0);
      }
    }
  }

  @Test
  public void searchMeta_quarantinedReplacement_queriesHealthyActiveGeneration() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("healthy");
      f.upsert(id, "{_id:1,title:'coffee'}");
      var active = f.runtime.reads().resolve(id, "");
      var definition = active.getDefinition();
      var manager = f.stopReconciliation();
      var identity =
          new JournalEntryIdentity(
              definition.getIndexId(),
              definition.getDatabase(),
              definition.getCollectionUuid(),
              definition.getName(),
              active.getGenerationId().generation.incrementUser());
      var quarantine =
          new QuarantinedIndex(
              identity,
              IndexDefinitionGeneration.Type.SEARCH,
              "Unsupported replacement",
              new BsonDocument());
      synchronized (manager) {
        manager.configState.incompatibleIndexes.addStagedIndex(quarantine);
      }
      var description = f.catalog.getIndex(GetIndexRequest.newBuilder().setIndexId(id).build());
      assertThat(description.getLifecycleState()).isEqualTo("FAILED");
      assertThat(description.getQueryable()).isTrue();

      var response =
          f.queries.searchMeta(
              SearchMetaRequest.newBuilder()
                  .setTargetIndexId(id)
                  .setQueryBson(bson("{exists:{path:'title'},count:{type:'total'}}"))
                  .build());

      assertThat(response.getGenerationId()).isEqualTo(active.getGenerationId().uniqueString());
      assertThat(metadata(response).getDocument("count").getInt64("total").getValue()).isEqualTo(1);
      synchronized (manager) {
        assertThat(manager.configState.readLeases.activeCount()).isEqualTo(0);
      }
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_vectorIndex_rejectsTypeAndReleasesLease() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("vector")
                      .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                      .setDefinitionBson(
                          bson(
                              "{fields:[{type:'vector',path:'v',numDimensions:3,"
                                  + "similarity:'cosine'}]}"))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      var manager = f.stopReconciliation();

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(
                      SearchMetaRequest.newBuilder()
                          .setTargetIndexId(id)
                          .setQueryBson(bson("{exists:{path:'title'},count:{type:'total'}}"))
                          .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(error.getStatus().getDescription())
          .isEqualTo("SearchMeta requires a search index");
      synchronized (manager) {
        assertThat(manager.configState.readLeases.activeCount()).isEqualTo(0);
      }
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void cursors_sameGeneration_isolatesNativeOriginAndDirectInvalidation() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("shared");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");
      var direct =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(1)
                  .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
                  .build());
      var nativeManager =
          new com.xgen.mongot.standalone.coexistence.NativeCursorManager(f.runtime.cursors());
      var generation = f.runtime.reads().resolve(id, "");
      var definition = generation.getDefinition();
      var nativeCursor =
          nativeManager.newCursor(
              definition.getDatabase(),
              definition.getLastObservedCollectionName(),
              definition.getCollectionUuid(),
              Optional.empty(),
              new com.xgen.mongot.cursor.CursorQuery.Search(
                  com.xgen.mongot.index.query.SearchQuery.fromBson(
                      BsonDocument.parse("{index:'shared',text:{path:'title',query:'coffee'}}"),
                      com.xgen.mongot.index.query.QueryOptimizationFlags.DEFAULT_OPTIONS)),
              com.xgen.mongot.cursor.batch.QueryCursorOptions.empty(),
              com.xgen.mongot.index.query.QueryOptimizationFlags.DEFAULT_OPTIONS,
              Optional.empty());

      assertThrows(
          com.xgen.mongot.cursor.MongotCursorNotFoundException.class,
          () ->
              nativeManager.getNextBatch(
                  direct.getCursorId(),
                  com.xgen.mongot.util.Bytes.ofMebi(1),
                  com.xgen.mongot.cursor.batch.QueryCursorOptions.empty()));
      nativeManager.killCursor(direct.getCursorId());
      assertThat(f.runtime.cursors().isDirectCursor(direct.getCursorId())).isTrue();
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.queries.getMore(
                              GetMoreRequest.newBuilder()
                                  .setCursorId(nativeCursor.cursorId)
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
      f.runtime.reads().invalidate(id);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.queries.getMore(
                              GetMoreRequest.newBuilder()
                                  .setCursorId(direct.getCursorId())
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
      var nativeBatch =
          nativeManager.getNextBatch(
              nativeCursor.cursorId,
              com.xgen.mongot.util.Bytes.ofMebi(1),
              com.xgen.mongot.cursor.batch.QueryCursorOptions.empty());

      assertThat(nativeBatch.batch.asArray().size()).isEqualTo(2);
      nativeManager.killCursor(nativeCursor.cursorId);
    }
  }

  @Test
  public void searchMeta_explicitTarget_selectsNamedIndexAndPreservesLegacyDefault()
      throws Exception {
    try (var f = new Fixture(data())) {
      String local = f.create("default");
      String selected = f.create("selected");
      f.upsert(local, "{_id:'a',title:'coffee'}");
      f.upsert(selected, "{_id:'a',title:'coffee'}");
      f.upsert(selected, "{_id:'b',title:'coffee'}");
      var query = metaRequest("{text:{path:'title',query:'coffee'},count:{type:'total'}}");

      var legacy = f.queries.searchMeta(query);
      var explicit = f.queries.searchMeta(query.toBuilder().setTargetIndexId(selected).build());

      assertThat(metadata(legacy).getDocument("count").getInt64("total").getValue()).isEqualTo(1);
      assertThat(metadata(explicit).getDocument("count").getInt64("total").getValue()).isEqualTo(2);
      assertThat(f.hasOpenCursors(selected)).isFalse();
    }
  }

  @Test
  public void listIndexes_paginationAndOwnershipFilter_returnsCompleteDistinctPages()
      throws Exception {
    try (var f = new Fixture(data())) {
      String first = f.create("one");
      String second = f.create("two");
      var request =
          com.xgen.mongot.standalone.grpc.ListIndexesRequest.newBuilder().setPageSize(1).build();

      var page = f.catalog.listIndexes(request);
      var next =
          f.catalog.listIndexes(request.toBuilder().setPageToken(page.getNextPageToken()).build());
      var remote =
          f.catalog.listIndexes(
              request.toBuilder()
                  .setOwnership(
                      com.xgen.mongot.standalone.grpc.IndexOwnership.INDEX_OWNERSHIP_REPLICATED)
                  .build());

      assertThat(java.util.Set.of(page.getIndexes(0).getIndexId(), next.getIndexes(0).getIndexId()))
          .containsExactly(first, second);
      assertThat(next.getNextPageToken()).isEmpty();
      assertThat(remote.getIndexesList()).isEmpty();
      assertThat(page.getIndexes(0).getOwnership())
          .isEqualTo(com.xgen.mongot.standalone.grpc.IndexOwnership.INDEX_OWNERSHIP_STANDALONE);
    }
  }

  @Test
  public void searchMeta_unchangedDefaultIndexBody_returnsDefaultCountWithoutCursor()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("default");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");

      var response = f.queries.searchMeta(metaRequest("{text:{path:'title',query:'coffee'}}"));

      assertThat(response.hasMetadataBson()).isTrue();
      assertThat(metadata(response))
          .isEqualTo(BsonDocument.parse("{count:{lowerBound:{$numberLong:'2'}}}"));
      assertThat(response.getGenerationId()).isNotEmpty();
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_facetsAcrossPartitions_matchesSearchMetadataAndReleasesCursor()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "meta",
              "{numPartitions:2,mappings:{dynamic:false,"
                  + "fields:{brand:{type:'token'},price:{type:'number'}}}}");
      f.upsert(id, "{_id:'a',brand:'Acme',price:2}");
      f.upsert(id, "{_id:'b',brand:'Acme',price:3}");
      f.upsert(id, "{_id:'c',brand:'Brew',price:4}");
      String body =
          "{index:'meta',facet:{facets:{brands:{type:'string',"
              + "path:'brand',numBuckets:1},prices:{type:'number',"
              + "path:'price',boundaries:[0,3,10]}}},count:{type:'total'}}";
      var expected =
          f.queries.search(
              QueryRequest.newBuilder().setIndexId(id).setQueryBson(bson(body)).build());

      var response = f.queries.searchMeta(metaRequest(body));

      assertThat(metadata(response))
          .isEqualTo(new RawBsonDocument(expected.getMetadataBson().toByteArray()));
      assertThat(metadata(response).getDocument("count").getInt64("total").getValue()).isEqualTo(3);
      assertThat(
              metadata(response)
                  .getDocument("facet")
                  .getDocument("brands")
                  .getArray("buckets")
                  .getFirst()
                  .asDocument()
                  .getInt64("count")
                  .getValue())
          .isEqualTo(2);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_sortedAggregationAcrossPartitions_preservesFirstLastAndSum()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("meta", "{numPartitions:2,mappings:{dynamic:true}}");
      f.upsert(id, "{_id:'a',price:2}");
      f.upsert(id, "{_id:'b',price:3}");
      f.upsert(id, "{_id:'c',price:4}");
      String body =
          "{index:'meta',sort:{price:-1},"
              + "facet:{facets:{prices:{type:'number',path:'price',"
              + "boundaries:[0,10],aggregations:{total:{type:'sum',"
              + "path:'price'},first:{type:'first',path:'price'},"
              + "last:{type:'last',path:'price'}}}}}}";

      var response = f.queries.searchMeta(metaRequest(body));

      var bucket =
          metadata(response)
              .getDocument("facet")
              .getDocument("prices")
              .getArray("buckets")
              .getFirst()
              .asDocument();
      assertThat(bucket.getNumber("total").doubleValue()).isEqualTo(9);
      assertThat(bucket.getNumber("first").doubleValue()).isEqualTo(4);
      assertThat(bucket.getNumber("last").doubleValue()).isEqualTo(2);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_missingIndex_usesCoupledEmptyIndexMetadata() throws Exception {
    try (var f = new Fixture(data())) {
      var response = f.queries.searchMeta(metaRequest("{text:{path:'title',query:'coffee'}}"));

      assertThat(metadata(response))
          .isEqualTo(BsonDocument.parse("{count:{total:{$numberLong:'0'}}}"));
      assertThat(response.getGenerationId()).isEmpty();
    }
  }

  @Test
  public void searchMeta_missingIndexQueryPlanner_returnsExplainWithoutMetadata() throws Exception {
    try (var f = new Fixture(data())) {
      var response =
          f.queries.searchMeta(
              metaRequest("{index:'absent',text:{path:'title',query:'coffee'}}").toBuilder()
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_QUERY_PLANNER)
                  .build());

      assertThat(response.getExplainBson()).isNotEmpty();
      var explain = new RawBsonDocument(response.getExplainBson().toByteArray());
      assertThat(explain.getDocument("metadata").getString("indexName").getValue())
          .isEqualTo("absent");
      assertThat(response.hasMetadataBson()).isFalse();
      assertThat(response.getGenerationId()).isEmpty();
    }
  }

  @Test
  public void searchMeta_missingIndexExecutionStats_returnsEmptyMetadataAndExplain()
      throws Exception {
    try (var f = new Fixture(data())) {
      var response =
          f.queries.searchMeta(
              metaRequest("{text:{path:'title',query:'coffee'}}").toBuilder()
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS)
                  .build());

      assertThat(response.getExplainBson()).isNotEmpty();
      var explain = new RawBsonDocument(response.getExplainBson().toByteArray());
      assertThat(explain.getDocument("metadata").getString("indexName").getValue())
          .isEqualTo("default");
      assertThat(metadata(response))
          .isEqualTo(BsonDocument.parse("{count:{total:{$numberLong:'0'}}}"));
      assertThat(response.getGenerationId()).isEmpty();
    }
  }

  @Test
  public void searchMeta_zeroMatches_returnsZeroWithRequestedCountType() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("default");
      f.upsert(id, "{_id:'a',title:'tea'}");

      var response = f.queries.searchMeta(metaRequest("{text:{path:'title',query:'coffee'}}"));

      assertThat(metadata(response))
          .isEqualTo(BsonDocument.parse("{count:{lowerBound:{$numberLong:'0'}}}"));
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_invalidQueryOnMissingIndex_validatesBeforeLookup() throws Exception {
    try (var f = new Fixture(data())) {
      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(
                      metaRequest(
                          "{index:'absent',text:{path:'title',query:'coffee'},unknown:true}")));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }
  }

  @Test
  public void searchMeta_identityAndGenerationFences_areEnforced() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("default");
      String other = f.create("other");
      var request = metaRequest("{text:{path:'title',query:'coffee'}}");
      var success = f.queries.searchMeta(request.toBuilder().setIndexId(id).build());

      var identityError =
          assertThrows(
              StatusRuntimeException.class,
              () -> f.queries.searchMeta(request.toBuilder().setIndexId(other).build()));
      var generationError =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(
                      request.toBuilder().setGenerationId(other + "-f1-u0-a0").build()));
      var malformed =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(
                      request.toBuilder().setGenerationId("bad-generation").build()));
      var fenced =
          f.queries.searchMeta(
              request.toBuilder().setGenerationId(success.getGenerationId()).build());

      assertThat(identityError.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
      assertThat(generationError.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
      assertThat(malformed.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(fenced.getGenerationId()).isEqualTo(success.getGenerationId());
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_missingFencedIndex_failsPrecondition() throws Exception {
    try (var f = new Fixture(data())) {
      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(
                      metaRequest("{text:{path:'title',query:'coffee'}}").toBuilder()
                          .setIndexId("000000000000000000000001")
                          .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
    }
  }

  @Test
  public void searchMeta_queryPlanner_returnsExplainWithoutMetadata() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("default");
      f.upsert(id, "{_id:'a',title:'coffee'}");

      var response =
          f.queries.searchMeta(
              metaRequest("{text:{path:'title',query:'coffee'}}").toBuilder()
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_QUERY_PLANNER)
                  .build());

      assertThat(response.hasMetadataBson()).isFalse();
      assertThat(
              new RawBsonDocument(response.getExplainBson().toByteArray())
                  .getDocument("query")
                  .getString("type")
                  .getValue())
          .isEqualTo("ConstantScoreQuery");
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_executionStats_returnsMetadataAndExplain() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("default");
      f.upsert(id, "{_id:'a',title:'coffee'}");

      var response =
          f.queries.searchMeta(
              metaRequest("{text:{path:'title',query:'coffee'}}").toBuilder()
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS)
                  .build());

      assertThat(metadata(response).getDocument("count").getInt64("lowerBound").getValue())
          .isEqualTo(1);
      assertThat(response.getExplainBson()).isNotEmpty();
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_liveDynamicFlags_respectsChangesWithoutRestart() throws Exception {
    var flags = DynamicFeatureFlagRegistry.communityDefault();
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            FeatureFlags.communityDefaults(),
            flags)) {
      String id = f.create("default", "{mappings:{dynamic:false,fields:{brand:{type:'token'}}}}");
      f.upsert(id, "{_id:'a',brand:'Acme'}");
      var request =
          metaRequest("{facet:{facets:{brands:{type:'string',path:'brand',numBuckets:2000}}}}");
      var disabled =
          assertThrows(StatusRuntimeException.class, () -> f.queries.searchMeta(request));

      flags.updateDynamicFeatureFlags(
          List.of(enabledFlag(DynamicFeatureFlags.ENABLE_10K_BUCKET_LIMIT)));
      var response = f.queries.searchMeta(request);
      flags.updateDynamicFeatureFlags(List.of());
      var reset = assertThrows(StatusRuntimeException.class, () -> f.queries.searchMeta(request));

      assertThat(disabled.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(reset.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(metadata(response).getDocument("facet").getDocument("brands").getArray("buckets"))
          .hasSize(1);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_aggregationDisabled_rejectsMetricSyntax() throws Exception {
    var flags = FeatureFlags.withDefaults().disable(Feature.SEARCH_AGGREGATION).build();
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            flags,
            DynamicFeatureFlagRegistry.communityDefault())) {
      String id = f.create("default");

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(
                      SearchMetaRequest.newBuilder()
                          .setQueryBson(aggregationRequest(id).getQueryBson())
                          .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_autoNumCandidatesDisabled_matchesSearchMetaValidation() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "default",
              "{mappings:{dynamic:false,fields:{embedding:"
                  + "{type:'vector',numDimensions:3,similarity:'cosine'}}}}");
      f.upsert(id, "{_id:'near',embedding:[1.0,0.0,0.0]}");
      var body = bson("{vectorSearch:{path:'embedding',queryVector:[1.0,0.0,0.0],limit:1}}");

      var metaError =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(SearchMetaRequest.newBuilder().setQueryBson(body).build()));
      var searchError =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.search(
                      QueryRequest.newBuilder().setIndexId(id).setQueryBson(body).build()));

      assertThat(metaError.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(searchError.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(searchError.getStatus().getDescription())
          .isEqualTo(metaError.getStatus().getDescription());
      assertThat(searchError).hasMessageThat().contains("numCandidates is required");
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_autoNumCandidatesDisabled_validatesBeforeIndexLookup() throws Exception {
    try (var f = new Fixture(data())) {
      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(
                      metaRequest(
                          "{vectorSearch:{path:'embedding',queryVector:[1.0,0.0,0.0],limit:1}}")));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(error).hasMessageThat().contains("numCandidates is required");
    }
  }

  @Test
  public void searchMeta_exactVectorSearchAcrossPartitions_returnsCountAndExplainWithoutCursor()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "default",
              "{numPartitions:2,mappings:{dynamic:false,fields:{embedding:"
                  + "{type:'vector',numDimensions:3,similarity:'cosine'}}}}");
      f.upsert(id, "{_id:'near',embedding:[1.0,0.0,0.0]}");
      f.upsert(id, "{_id:'far',embedding:[0.0,1.0,0.0]}");
      f.upsert(id, "{_id:'missing'}");
      String body =
          "{vectorSearch:{path:'embedding',queryVector:[1.0,0.0,0.0],exact:true,limit:2},"
              + "count:{type:'total'}}";
      var expected =
          f.queries.search(
              QueryRequest.newBuilder().setIndexId(id).setQueryBson(bson(body)).build());

      var response =
          f.queries.searchMeta(
              metaRequest(body).toBuilder()
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS)
                  .build());

      assertThat(metadata(response))
          .isEqualTo(new RawBsonDocument(expected.getMetadataBson().toByteArray()));
      assertThat(metadata(response).getDocument("count").getInt64("total").getValue()).isEqualTo(2);
      assertThat(response.getExplainBson()).isNotEmpty();
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_autoNumCandidatesEnabled_acceptsOmittedNumCandidates() throws Exception {
    Similarity.load();
    var flags =
        FeatureFlags.withDefaults()
            .enable(Feature.INDEX_FEATURE_VERSION_FOUR)
            .enable(Feature.AUTO_NUM_CANDIDATES)
            .build();
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            flags,
            DynamicFeatureFlagRegistry.communityDefault())) {
      String id =
          f.create(
              "default",
              "{mappings:{dynamic:false,fields:{embedding:"
                  + "{type:'vector',numDimensions:3,similarity:'cosine'}}}}");
      f.upsert(id, "{_id:'near',embedding:[1.0,0.0,0.0]}");

      var response =
          f.queries.searchMeta(
              metaRequest("{vectorSearch:{path:'embedding',queryVector:[1.0,0.0,0.0],limit:1}}"));

      assertThat(metadata(response))
          .isEqualTo(BsonDocument.parse("{count:{lowerBound:{$numberLong:'1'}}}"));
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_retainedCursorCapacityFull_stillSucceeds() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("default");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      var field = StandaloneGrpcServer.class.getDeclaredField("queries");
      field.setAccessible(true);
      var capacityField = StandaloneQueryService.class.getDeclaredField("capacity");
      capacityField.setAccessible(true);
      var capacity = (java.util.concurrent.Semaphore) capacityField.get(field.get(f.server));
      assertThat(capacity.drainPermits()).isEqualTo(1024);

      var response = f.queries.searchMeta(metaRequest("{text:{path:'title',query:'coffee'}}"));

      assertThat(metadata(response).getDocument("count").getInt64("lowerBound").getValue())
          .isEqualTo(1);
      assertThat(capacity.availablePermits()).isEqualTo(0);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_stopWordsAcrossStringLayouts_consumeNoBooleanClauses() throws Exception {
    try (var f = new Fixture(data())) {
      String mapping =
          """
          {analyzer:'lucene.english',mappings:{fields:{'a.b':{type:'string',indexOptions:'docs'},
            a:{type:'document',fields:{b:{type:'string',indexOptions:'positions'}}}}}}
          """;
      String id = f.create("stop-words", mapping);
      f.upsert(id, "{_id:1,'a.b':'coffee'}");
      f.upsert(id, "{_id:2,a:{b:'coffee'}}");

      int previous = IndexSearcher.getMaxClauseCount();
      IndexSearcher.setMaxClauseCount(4);
      try {
        var found = f.query(id, "{search:{path:'a.b',query:['coffee','the','a','and','of']}}");
        var phrase =
            f.query(id, "{search:{path:'a.b',query:['coffee','the','a','and','of'],phrase:{}}}");

        assertThat(hitIds(found)).containsExactly(1, 2);
        assertThat(hitIds(phrase)).containsExactly(2);
      } finally {
        IndexSearcher.setMaxClauseCount(previous);
      }
    }
  }

  @Test
  public void search_largeStoredHits_surviveFirstAndSubsequentPages() throws Exception {
    try (var f = new Fixture(data())) {
      var id = f.create("large", "{storedSource:true,mappings:{fields:{title:{type:'string'}}}}");
      String payload = "x".repeat(5 * 1024 * 1024);
      f.upsert(id, "{_id:1,title:'coffee',payload:'" + payload + "'}");
      f.upsert(id, "{_id:2,title:'coffee',payload:'" + payload + "'}");
      var queries = f.queries.withMaxInboundMessageSize(8 * 1024 * 1024);
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setBatchSize(1)
              .setQueryBson(bson("{text:{path:'title',query:'coffee'},returnStoredSource:true}"))
              .build();

      var first = queries.search(request);
      var second =
          queries.getMore(GetMoreRequest.newBuilder().setCursorId(first.getCursorId()).build());

      var firstHit =
          new RawBsonDocument(first.getBatchBson().toByteArray())
              .getArray("results")
              .getFirst()
              .asDocument()
              .getDocument("storedSource");
      var secondHit =
          new RawBsonDocument(second.getBatchBson().toByteArray())
              .getArray("results")
              .getFirst()
              .asDocument()
              .getDocument("storedSource");
      assertThat(firstHit.getString("payload").getValue()).isEqualTo(payload);
      assertThat(secondHit.getString("payload").getValue()).isEqualTo(payload);
      assertThat(firstHit.get("_id")).isNotEqualTo(secondHit.get("_id"));
    }
  }

  @Test
  public void search_combinedResponseLimit_splitsHitsAndPreservesTheExhaustedEnginePage()
      throws Exception {
    try (var f = new Fixture(queryConfigWithLimit(148))) {
      var id = f.create("paged");
      f.upsert(id, "{_id:1,title:'coffee'}");
      f.upsert(id, "{_id:2,title:'coffee'}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
              .build();

      var first = f.queries.search(request);
      assertThat(f.hasOpenCursors(id)).isFalse();
      var service = StandaloneGrpcServer.class.getDeclaredField("queries");
      service.setAccessible(true);
      ((StandaloneQueryService) service.get(f.server)).expireIdle();
      var second =
          f.queries.getMore(
              GetMoreRequest.newBuilder().setCursorId(first.getCursorId()).setBatchSize(1).build());

      assertThat(first.getSerializedSize()).isAtMost(148);
      assertThat(second.getSerializedSize()).isAtMost(148);
      assertThat(second.getCursorId()).isEqualTo(0);
      var firstIds = hitIds(new RawBsonDocument(first.getBatchBson().toByteArray()));
      var secondIds = hitIds(new RawBsonDocument(second.getBatchBson().toByteArray()));
      assertThat(firstIds).hasSize(1);
      assertThat(secondIds).hasSize(1);
      assertThat(firstIds).isNotEqualTo(secondIds);
    }
  }

  @Test
  public void getMore_oversizedStoredHit_releasesSingleAndPartitionedCursors() throws Exception {
    try (var f = new Fixture(queryConfigWithLimit(256))) {
      assertOversizedStoredHit(f, 1);
      assertOversizedStoredHit(f, 2);
    }
  }

  private static void assertOversizedStoredHit(Fixture f, int partitions) throws Exception {
    var id =
        f.create(
            "oversized-" + partitions,
            "{numPartitions:%d,storedSource:true,mappings:{fields:{rank:{type:'number'}}}}"
                .formatted(partitions));
    f.upsert(id, "{_id:1,rank:1}");
    f.upsert(id, "{_id:2,rank:2,payload:'" + "x".repeat(200) + "'}");
    var first =
        f.queries.search(
            QueryRequest.newBuilder()
                .setIndexId(id)
                .setBatchSize(1)
                .setQueryBson(bson("{exists:{path:'rank'},sort:{rank:1},returnStoredSource:true}"))
                .build());
    var more = GetMoreRequest.newBuilder().setCursorId(first.getCursorId()).build();

    var error = assertThrows(StatusRuntimeException.class, () -> f.queries.getMore(more));

    assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(f.hasOpenCursors(id)).isFalse();
    assertThat(
            assertThrows(StatusRuntimeException.class, () -> f.queries.getMore(more))
                .getStatus()
                .getCode())
        .isEqualTo(Status.Code.NOT_FOUND);
  }

  @Test
  public void search_emptyHitsAndOversizedEnvelope_rejectsAndClosesCursor() throws Exception {
    try (var f = new Fixture(queryConfigWithLimit(64))) {
      var id = f.create("empty");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
              .build();

      var error = assertThrows(StatusRuntimeException.class, () -> f.queries.search(request));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  private StandaloneConfig queryConfigWithLimit(int bytes) {
    var base = StandaloneConfig.development(data(), 0);
    return new StandaloneConfig(
        base.dataPath(),
        base.address(),
        new StandaloneConfig.Limits(bytes, 100, 1000, bytes),
        base.maxInFlightRequests(),
        base.maxInFlightBytes(),
        base.minFreeDiskBytes(),
        base.commitInterval(),
        base.refreshInterval(),
        base.maxRpcDuration(),
        base.tls(),
        base.principals());
  }

  @Test
  public void searchMeta_combinedResponseLimit_rejectsEnvelopeOverflowAndReleasesCursor()
      throws Exception {
    int responseSize;
    try (var f = new Fixture(data())) {
      f.create("default");
      responseSize =
          f.queries
              .searchMeta(metaRequest("{text:{path:'title',query:'coffee'}}"))
              .getSerializedSize();
    }
    try (var f = new Fixture(queryConfigWithLimit(responseSize - 1))) {
      String id = f.create("default");

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () -> f.queries.searchMeta(metaRequest("{text:{path:'title',query:'coffee'}}")));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
      assertThat(f.hasOpenCursors(id)).isFalse();
      assertThat(
              f.queries
                  .searchMeta(metaRequest("{index:'absent',text:{path:'title',query:'coffee'}}"))
                  .hasMetadataBson())
          .isTrue();
    }
  }

  @Test
  public void searchMeta_returnScopeWithoutReturnStoredSourceOption_usesMetadataOnlyValidation()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "default",
              "{mappings:{dynamic:false,"
                  + "fields:{variants:{type:'embeddedDocuments',dynamic:true,"
                  + "storedSource:true}}}}");
      f.upsert(id, "{_id:'a',variants:[{price:2},{price:3}]}");

      var response =
          f.queries.searchMeta(
              metaRequest(
                  "{exists:{path:'variants.price'},"
                      + "returnScope:{path:'variants'},count:{type:'total'}}"));

      assertThat(metadata(response).getDocument("count").getInt64("total").getValue()).isEqualTo(2);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_optionalHitFeatures_areAcceptedWithoutStoredSource() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("default");
      f.upsert(id, "{_id:'a',title:'coffee'}");

      var response =
          f.queries.searchMeta(
              metaRequest(
                  "{text:{path:'title',query:'coffee'},"
                      + "highlight:{path:'title'},scoreDetails:true,sort:{title:1},"
                      + "returnStoredSource:false}"));

      assertThat(metadata(response).getDocument("count").getInt64("lowerBound").getValue())
          .isEqualTo(1);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_unknownExplainAndMalformedBson_areInvalidArguments() throws Exception {
    try (var f = new Fixture(data())) {
      var badExplain =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(
                      metaRequest("{text:{path:'title',query:'coffee'}}").toBuilder()
                          .setExplainVerbosityValue(99)
                          .build()));
      var badBson =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.searchMeta(
                      SearchMetaRequest.newBuilder()
                          .setQueryBson(ByteString.copyFromUtf8("bad bson"))
                          .build()));

      assertThat(badExplain.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(badBson.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }
  }

  @Test
  public void searchMeta_dateFacets_preserveBsonDateKeys() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("default", "{mappings:{dynamic:false,fields:{created:{type:'date'}}}}");
      f.upsert(id, "{_id:'a',created:{$date:'2025-06-01T00:00:00Z'}}");

      var response =
          f.queries.searchMeta(
              metaRequest(
                  "{facet:{facets:{dates:{type:'date',path:'created',"
                      + "boundaries:[{$date:'2025-01-01T00:00:00Z'},"
                      + "{$date:'2026-01-01T00:00:00Z'}]}}}}"));

      var bucket =
          metadata(response)
              .getDocument("facet")
              .getDocument("dates")
              .getArray("buckets")
              .getFirst()
              .asDocument();
      assertThat(bucket.get("_id").isDateTime()).isTrue();
      assertThat(bucket.getDateTime("_id").getValue())
          .isEqualTo(java.time.Instant.parse("2025-01-01T00:00:00Z").toEpochMilli());
      assertThat(bucket.getInt64("count").getValue()).isEqualTo(1);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_legacySortAndCountThreshold_doNotLimitFacetPopulation() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("default", "{mappings:{dynamic:false,fields:{brand:{type:'token'}}}}");
      f.upsert(id, "{_id:'a',brand:'Acme'}");
      f.upsert(id, "{_id:'b',brand:'Acme'}");
      f.upsert(id, "{_id:'c',brand:'Acme'}");

      var response =
          f.queries.searchMeta(
              metaRequest(
                  "{facet:{facets:{brands:{type:'string',path:'brand'}}},"
                      + "sort:{missing:1},count:{type:'lowerBound',threshold:1}}"));

      assertThat(metadata(response).getDocument("count").getInt64("lowerBound").getValue())
          .isEqualTo(3);
      assertThat(
              metadata(response)
                  .getDocument("facet")
                  .getDocument("brands")
                  .getArray("buckets")
                  .getFirst()
                  .asDocument()
                  .getInt64("count")
                  .getValue())
          .isEqualTo(3);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  private static SearchMetaRequest metaRequest(String body) {
    return SearchMetaRequest.newBuilder().setQueryBson(bson(body)).build();
  }

  private static BsonDocument metadata(
      com.xgen.mongot.standalone.grpc.SearchMetaResponse response) {
    return new RawBsonDocument(response.getMetadataBson().toByteArray());
  }

  @Test
  public void search_defaultAggregationConfiguration_returnsFacetMetrics() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("aggregation");
      f.upsert(id, "{_id:'a',price:2}");
      f.upsert(id, "{_id:'b',price:3}");

      var response = f.queries.search(aggregationRequest(id));

      var bucket =
          new RawBsonDocument(response.getMetadataBson().toByteArray())
              .getDocument("facet")
              .getDocument("prices")
              .getArray("buckets")
              .getFirst()
              .asDocument();
      assertThat(bucket.getNumber("total").doubleValue()).isEqualTo(5.0);
      assertThat(response.getCursorId()).isEqualTo(0);
    }
  }

  @Test
  public void search_aggregationDisabled_rejectsFacetMetrics() throws Exception {
    var flags = FeatureFlags.withDefaults().disable(Feature.SEARCH_AGGREGATION).build();
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            flags,
            DynamicFeatureFlagRegistry.communityDefault())) {
      String id = f.create("aggregation-disabled");

      var error =
          assertThrows(
              StatusRuntimeException.class, () -> f.queries.search(aggregationRequest(id)));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(error).hasMessageThat().contains("aggregations");
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_bucketLimitFlagChanges_updatesParsingWithoutRestart() throws Exception {
    var dynamicFlags = DynamicFeatureFlagRegistry.communityDefault();
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            FeatureFlags.communityDefaults(),
            dynamicFlags)) {
      String id =
          f.create("large-facet", "{mappings:{dynamic:false,fields:{brand:{type:'token'}}}}");
      f.upsert(id, "{_id:'a',brand:'Acme'}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(
                  bson("{facet:{facets:{brands:{type:'string',path:'brand',numBuckets:2000}}}}"))
              .build();

      var disabled = assertThrows(StatusRuntimeException.class, () -> f.queries.search(request));
      assertThat(disabled.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);

      dynamicFlags.updateDynamicFeatureFlags(
          List.of(enabledFlag(DynamicFeatureFlags.ENABLE_10K_BUCKET_LIMIT)));
      var response = f.queries.search(request);
      var buckets =
          new RawBsonDocument(response.getMetadataBson().toByteArray())
              .getDocument("facet")
              .getDocument("brands")
              .getArray("buckets");
      assertThat(buckets).hasSize(1);
      assertThat(buckets.get(0).asDocument().getString("_id").getValue()).isEqualTo("Acme");
      assertThat(buckets.get(0).asDocument().getInt64("count").getValue()).isEqualTo(1);

      dynamicFlags.updateDynamicFeatureFlags(List.of());
      var reset = assertThrows(StatusRuntimeException.class, () -> f.queries.search(request));
      assertThat(reset.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_scopedSortFlagChanges_updatesParsingAndExecution() throws Exception {
    var dynamicFlags = DynamicFeatureFlagRegistry.communityDefault();
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            FeatureFlags.communityDefaults(),
            dynamicFlags)) {
      String id =
          f.create(
              "scoped-sort",
              "{mappings:{dynamic:false,fields:{title:{type:'string'},"
                  + "variants:{type:'embeddedDocuments',dynamic:true}}}}");
      f.upsert(
          id, "{_id:'a',title:'coffee',variants:[{price:1,inStock:false},{price:9,inStock:true}]}");
      f.upsert(id, "{_id:'b',title:'coffee',variants:[{price:4,inStock:true}]}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(
                  bson(
                      """
                      {text:{path:'title',query:'coffee'},sort:{'variants.price':{
                        order:1,embeddedDocument:{path:'variants',
                          operator:{equals:{path:'variants.inStock',value:true}}}}}}
                      """))
              .build();

      var disabled = assertThrows(StatusRuntimeException.class, () -> f.queries.search(request));
      assertThat(disabled.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);

      dynamicFlags.updateDynamicFeatureFlags(
          List.of(enabledFlag(DynamicFeatureFlags.ENABLE_EMBEDDED_SCOPED_SORT)));
      var response = f.queries.search(request);
      var results = new RawBsonDocument(response.getBatchBson().toByteArray()).getArray("results");
      assertThat(results).hasSize(2);
      assertThat(results.get(0).asDocument().getString("_id").getValue()).isEqualTo("b");
      assertThat(results.get(1).asDocument().getString("_id").getValue()).isEqualTo("a");

      dynamicFlags.updateDynamicFeatureFlags(List.of());
      var reset = assertThrows(StatusRuntimeException.class, () -> f.queries.search(request));
      assertThat(reset.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  private static QueryRequest aggregationRequest(String id) {
    return QueryRequest.newBuilder()
        .setIndexId(id)
        .setQueryBson(
            bson(
                """
                {facet:{facets:{prices:{type:'number',path:'price',boundaries:[0,10],
                  aggregations:{total:{type:'sum',path:'price'}}}}}}
                """))
        .build();
  }

  private static DynamicFeatureFlagConfig enabledFlag(DynamicFeatureFlags flag) {
    return new DynamicFeatureFlagConfig(
        flag.getName(),
        DynamicFeatureFlagConfig.Phase.ENABLED,
        List.of(),
        List.of(),
        100,
        DynamicFeatureFlagConfig.Scope.MONGOT_CLUSTER);
  }

  @Test
  public void mappingUpdate_additiveFields_preservesContentAndDeletionsAcrossRestart()
      throws Exception {
    Path directory = data();
    String id;
    String next =
        "{numPartitions:2,storedSource:true,mappings:{dynamic:false,fields:"
            + "{title:{type:'string'},category:{type:'token'}}}}";
    try (var f = new Fixture(directory)) {
      id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("preserved")
                      .setType(IndexType.INDEX_TYPE_SEARCH)
                      .setDefinitionBson(
                          bson(
                              "{numPartitions:2,storedSource:true,mappings:{dynamic:false,fields:"
                                  + "{title:{type:'string'}}}}"))
                      .build())
              .getIndexId();
      String previous = f.ready(id, 1).getGenerationId();
      f.upsert(id, "{_id:'a',title:'coffee',category:'books'}");
      f.upsert(id, "{_id:'b',title:'coffee',category:'books'}");
      f.docs.delete(
          DeleteRequest.newBuilder()
              .setIndexId(id)
              .addIdsBson(bson("{_id:'b'}"))
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .build());

      f.catalog.updateIndex(
          UpdateIndexRequest.newBuilder()
              .setIndexId(id)
              .setExpectedRevision(1)
              .setUpdateMode(
                  com.xgen.mongot.standalone.grpc.IndexUpdateMode
                      .INDEX_UPDATE_MODE_REQUIRE_PRESERVE)
              .setDefinitionBson(bson(next))
              .build());
      var changed = f.ready(id, 2);

      assertThat(changed.getGenerationId()).isEqualTo(previous);
      assertThat(f.results(id, "coffee").getArray("results")).hasSize(1);
      assertThat(f.query(id, "{equals:{path:'category',value:'books'}}").getArray("results"))
          .isEmpty();
      assertThat(
              f.query(id, "{text:{path:'title',query:'coffee'},returnStoredSource:true}")
                  .getArray("results")
                  .getFirst()
                  .asDocument()
                  .getDocument("storedSource")
                  .getString("category")
                  .getValue())
          .isEqualTo("books");
      f.docs.upsert(
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setGenerationId(previous)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .addDocumentsBson(bson("{_id:'a',title:'coffee',category:'books'}"))
              .build());
      f.upsert(id, "{_id:'a',title:'coffee',category:'books'}");
      assertThat(f.query(id, "{equals:{path:'category',value:'books'}}").getArray("results"))
          .hasSize(1);
    }

    try (var f = new Fixture(directory)) {
      f.ready(id, 2);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
      assertThat(f.results(id, "coffee").getArray("results")).hasSize(1);
      assertThat(f.query(id, "{equals:{path:'category',value:'books'}}").getArray("results"))
          .hasSize(1);
      f.upsert(id, "{_id:'c',title:'coffee',category:'books'}");
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(2);
    }
  }

  @Test
  public void mappingUpdate_identicalDefinition_retainsRevisionGenerationAndCursor()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("no-op");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");
      var original = f.ready(id, 1);
      var cursor =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(1)
                  .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
                  .build());

      var result =
          f.catalog.updateIndex(
              UpdateIndexRequest.newBuilder()
                  .setIndexId(id)
                  .setExpectedRevision(1)
                  .setDefinitionBson(original.getDesiredDefinitionBson())
                  .build());

      assertThat(result.getDesiredRevision()).isEqualTo(1);
      assertThat(result.getGenerationId()).isEqualTo(original.getGenerationId());
      assertThat(
              new RawBsonDocument(
                      f.queries
                          .getMore(
                              GetMoreRequest.newBuilder().setCursorId(cursor.getCursorId()).build())
                          .getBatchBson()
                          .toByteArray())
                  .getArray("results"))
          .hasSize(1);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(2);
    }
  }

  @Test
  public void mappingUpdate_queryAnalyzer_changesMatchingWithoutReindexing() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("query-analysis");
      f.upsert(id, "{_id:'a',title:'Coffee'}");
      assertThat(f.results(id, "COFFEE").getArray("results")).hasSize(1);

      f.catalog.updateIndex(
          UpdateIndexRequest.newBuilder()
              .setIndexId(id)
              .setExpectedRevision(1)
              .setDefinitionBson(bson("{mappings:{dynamic:true},searchAnalyzer:'lucene.keyword'}"))
              .build());
      f.ready(id, 2);

      assertThat(f.results(id, "COFFEE").getArray("results")).isEmpty();
      assertThat(f.results(id, "coffee").getArray("results")).hasSize(1);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
    }
  }

  @Test
  public void mappingUpdate_requirePreserve_rejectsIncompatibleDefinitionWithoutMutation()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("reject-change");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      var original = f.ready(id, 1);

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.catalog.updateIndex(
                      UpdateIndexRequest.newBuilder()
                          .setIndexId(id)
                          .setExpectedRevision(1)
                          .setUpdateMode(
                              com.xgen.mongot.standalone.grpc.IndexUpdateMode
                                  .INDEX_UPDATE_MODE_REQUIRE_PRESERVE)
                          .setDefinitionBson(
                              bson("{mappings:{dynamic:true},analyzer:'lucene.keyword'}"))
                          .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
      assertThat(f.ready(id, 1).getGenerationId()).isEqualTo(original.getGenerationId());
      assertThat(f.results(id, "coffee").getArray("results")).hasSize(1);
    }
  }

  @Test
  public void search_queryPlanner_returnsPlanWithoutHitsOrCursor() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("explain-plan");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");

      var response =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setQueryBson(bson("{text:{path:'title',query:'COFFEE'}}"))
                  .setBatchSize(1)
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_QUERY_PLANNER)
                  .build());

      var explain = new RawBsonDocument(response.getExplainBson().toByteArray());
      assertThat(explain.getDocument("query").getString("type").getValue()).isEqualTo("TermQuery");
      assertThat(explain.getDocument("query").containsKey("stats")).isFalse();
      assertThat(explain.containsKey("joins")).isFalse();
      assertThat(explain.getDocument("luceneQuery").getString("analyzed").getValue())
          .contains("title:coffee");
      assertThat(explain.getDocument("luceneQuery").getString("rewritten").getValue())
          .contains("title:coffee");
      assertThat(explain.getDocument("metadata").getString("indexName").getValue())
          .isEqualTo("explain-plan");
      assertThat(new RawBsonDocument(response.getBatchBson().toByteArray()).getArray("results"))
          .isEmpty();
      assertThat(response.getCursorId()).isEqualTo(0);
      assertThat(response.getGenerationId()).isNotEmpty();
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_fuzzyExplain_preservesAnalyzedTermsWhenRewriteMatchesNothing()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("explain-fuzzy", "{analyzer:'lucene.english',mappings:{dynamic:true}}");
      f.upsert(id, "{_id:'a',title:'fox'}");

      var response =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setQueryBson(
                      bson("{text:{path:'title',query:'THE RUNNING',fuzzy:{maxEdits:1}}}"))
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS)
                  .build());

      var details =
          new RawBsonDocument(response.getExplainBson().toByteArray()).getDocument("luceneQuery");
      assertThat(details.getString("analyzed").getValue()).contains("title:run~1");
      assertThat(details.getString("analyzed").getValue()).doesNotContain("THE");
      assertThat(details.getString("analyzed").getValue()).doesNotContain("title:the");
      assertThat(details.getString("rewritten").getValue()).contains("MatchNoDocsQuery");
      assertThat(new RawBsonDocument(response.getBatchBson().toByteArray()).getArray("results"))
          .isEmpty();
    }
  }

  @Test
  public void search_phraseExplain_showsStemmedTermsAndPhraseStructure() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("explain-phrase", "{analyzer:'lucene.english',mappings:{dynamic:true}}");
      f.upsert(id, "{_id:'a',title:'running foxes'}");

      var response =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setQueryBson(bson("{phrase:{path:'title',query:'RUNNING FOXES'}}"))
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_ALL_PLANS_EXECUTION)
                  .build());

      var details =
          new RawBsonDocument(response.getExplainBson().toByteArray()).getDocument("luceneQuery");
      assertThat(details.getString("analyzed").getValue()).contains("title:\"run fox\"");
      assertThat(details.getString("rewritten").getValue()).contains("title:\"run fox\"");
      assertThat(new RawBsonDocument(response.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
    }
  }

  @Test
  public void search_oversizedExplain_releasesCursorAndDoesNotLeakTracing() throws Exception {
    var base = StandaloneConfig.development(data(), 0);
    var config =
        new StandaloneConfig(
            base.dataPath(),
            base.address(),
            new StandaloneConfig.Limits(128, 100, 1000, 256),
            1,
            base.maxInFlightBytes(),
            base.minFreeDiskBytes(),
            base.commitInterval(),
            base.refreshInterval(),
            base.maxRpcDuration(),
            base.tls(),
            base.principals());
    try (var f = new Fixture(config)) {
      String id = f.create("explain-size-limit");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
              .setBatchSize(1)
              .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS)
              .build();

      var error = assertThrows(StatusRuntimeException.class, () -> f.queries.search(request));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
      assertThat(f.hasOpenCursors(id)).isFalse();
      f.awaitRpcDelivery();
      var ordinary = f.queries.search(request.toBuilder().clearExplainVerbosity().build());
      assertThat(ordinary.getExplainBson()).isEmpty();
      assertThat(new RawBsonDocument(ordinary.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
      f.awaitRpcDelivery();
      f.queries.killCursor(
          KillCursorRequest.newBuilder().setCursorId(ordinary.getCursorId()).build());
    }
  }

  @Test
  public void search_executionStats_restoresTracingAcrossBatchesAndClosesExhaustedCursor()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("explain-execution");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
              .setBatchSize(1)
              .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS)
              .build();

      var first = f.queries.search(request);
      var next =
          f.queries.getMore(
              GetMoreRequest.newBuilder()
                  .setCursorId(first.getCursorId())
                  .setBatchSize(100)
                  .build());

      var initialExplain = new RawBsonDocument(first.getExplainBson().toByteArray());
      var nextExplain = new RawBsonDocument(next.getExplainBson().toByteArray());
      assertThat(initialExplain.getDocument("query").containsKey("stats")).isTrue();
      assertThat(nextExplain.getDocument("query").containsKey("stats")).isTrue();
      assertThat(nextExplain.getDocument("luceneQuery"))
          .isEqualTo(initialExplain.getDocument("luceneQuery"));
      assertThat(initialExplain.getDocument("resourceUsage").getNumber("numBatches").intValue())
          .isEqualTo(1);
      assertThat(nextExplain.getDocument("resourceUsage").getNumber("numBatches").intValue())
          .isEqualTo(2);
      assertThat(first.getCursorId()).isNotEqualTo(0);
      assertThat(new RawBsonDocument(first.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
      assertThat(new RawBsonDocument(next.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
      assertThat(next.getCursorId()).isEqualTo(0);
      assertThat(next.getGenerationId()).isEqualTo(first.getGenerationId());
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.queries.getMore(
                              GetMoreRequest.newBuilder().setCursorId(first.getCursorId()).build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
      assertThat(
              f.queries
                  .search(request.toBuilder().clearExplainVerbosity().build())
                  .getExplainBson())
          .isEmpty();
    }
  }

  @Test
  public void search_allPlansExecution_returnsStatsAndSupportsKillingCursor() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("explain-all");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");

      var response =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
                  .setBatchSize(1)
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_ALL_PLANS_EXECUTION)
                  .build());
      f.queries.killCursor(
          KillCursorRequest.newBuilder().setCursorId(response.getCursorId()).build());

      assertThat(
              new RawBsonDocument(response.getExplainBson().toByteArray())
                  .getDocument("query")
                  .containsKey("stats"))
          .isTrue();
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.queries.getMore(
                              GetMoreRequest.newBuilder()
                                  .setCursorId(response.getCursorId())
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
    }
  }

  @Test
  public void search_unknownExplainVerbosity_rejectsRequest() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("explain-invalid");

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.search(
                      QueryRequest.newBuilder()
                          .setIndexId(id)
                          .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
                          .setExplainVerbosityValue(99)
                          .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(f.results(id, "coffee").getArray("results")).isEmpty();
    }
  }

  @Test
  public void deleteByQuery_singleOperatorCompound_matchesSearchSemantics() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-single-clause");
      f.upsert(id, "{_id:'remove',title:'coffee'}");
      f.upsert(id, "{_id:'keep',title:'tea'}");
      String predicate = "{compound:{filter:{text:{path:'title',query:'coffee'}}}}";
      assertThat(f.query(id, predicate).getArray("results")).hasSize(1);

      var result =
          f.docs.deleteByQuery(
              DeleteByQueryRequest.newBuilder()
                  .setIndexId(id)
                  .setSearchQueryBson(bson(predicate))
                  .build());

      assertThat(result.getProcessedCount()).isEqualTo(1);
      assertThat(f.results(id, "tea").getArray("results")).hasSize(1);
    }
  }

  @Test
  public void deleteByQuery_singleOperatorCompound_rejectsNestedUnsupportedOperator()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-single-unsupported");
      f.upsert(id, "{_id:'keep',title:'coffee'}");

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.docs.deleteByQuery(
                      DeleteByQueryRequest.newBuilder()
                          .setIndexId(id)
                          .setSearchQueryBson(
                              bson(
                                  "{compound:{filter:{compound:{must:{"
                                      + "knnBeta:{path:'v',vector:[1,0,0],k:1}}}}}}"))
                          .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
    }
  }

  @Test
  public void deleteByQuery_vectorClauseLimit_returnsResourceExhaustedWithoutDeleting()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("delete-clause-limit")
                      .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                      .setDefinitionBson(
                          bson(
                              "{fields:[{type:'vector',path:'v',numDimensions:3,"
                                  + "similarity:'cosine'},"
                                  + "{type:'filter',path:'value'}]}"))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      f.upsert(id, "{_id:'keep',value:1,v:[1,0,0]}");
      var clauses =
          java.util.stream.IntStream.range(0, 2000)
              .mapToObj(
                  i -> BsonDocument.parse("{value:{$gt:" + (i * 2) + ",$lt:" + (i * 2 + 2) + "}}"))
              .collect(java.util.stream.Collectors.toCollection(org.bson.BsonArray::new));
      var predicate = new BsonDocument("$or", clauses);

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.docs.deleteByQuery(
                      DeleteByQueryRequest.newBuilder()
                          .setIndexId(id)
                          .setVectorFilterBson(
                              ByteString.copyFrom(StandaloneDefinitionValidator.encode(predicate)))
                          .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
    }
  }

  @Test
  public void deleteByQuery_smallBatchByteLimit_splitsInternalDeletes() throws Exception {
    var base = StandaloneConfig.development(data(), 0);
    var config =
        new StandaloneConfig(
            base.dataPath(),
            base.address(),
            new StandaloneConfig.Limits(64, 100, 1000, 64),
            base.maxInFlightRequests(),
            base.maxInFlightBytes(),
            base.minFreeDiskBytes(),
            base.commitInterval(),
            base.refreshInterval(),
            base.maxRpcDuration(),
            base.tls(),
            base.principals());
    try (var f = new Fixture(config, new io.grpc.Metadata())) {
      String id = f.create("delete-batches");
      f.upsert(id, "{_id:'document-one',title:'coffee'}");
      f.upsert(id, "{_id:'document-two',title:'coffee'}");
      f.upsert(id, "{_id:'document-three',title:'coffee'}");
      f.upsert(id, "{_id:'document-four',title:'coffee'}");

      var result =
          f.docs.deleteByQuery(
              DeleteByQueryRequest.newBuilder().setIndexId(id).setMatchAll(true).build());

      assertThat(result.getProcessedCount()).isEqualTo(4);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(0);
    }
  }

  @Test
  public void deleteByQuery_moreThanTenThousandMatches_streamsWholeEmbeddedBlocks()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "delete-large",
              "{numPartitions:2,mappings:{dynamic:true,fields:{"
                  + "items:{type:'embeddedDocuments',dynamic:true}}}}");
      f.upsertMany(id, 10001, i -> "{_id:" + i + ",items:[{value:'remove'},{value:'remove'}]}");
      f.upsert(id, "{_id:'keep',title:'tea'}");
      var request =
          DeleteByQueryRequest.newBuilder()
              .setIndexId(id)
              .setSearchQueryBson(
                  bson(
                      "{embeddedDocument:{path:'items',operator:{"
                          + "text:{path:'items.value',query:'remove'}}}}"));

      var preview = f.docs.deleteByQuery(request.clone().setDryRun(true).build());
      assertThat(preview.getMatchedCount()).isEqualTo(10001);
      assertThat(preview.getProcessedCount()).isEqualTo(0);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(10002);

      var deleted = f.docs.deleteByQuery(request.build());

      assertThat(deleted.getMatchedCount()).isEqualTo(10001);
      assertThat(deleted.getProcessedCount()).isEqualTo(10001);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
      assertThat(f.stats(id).getLuceneDocumentCount()).isEqualTo(1);
      assertThat(f.results(id, "tea").getArray("results")).hasSize(1);
    }
  }

  @Test
  public void deleteByQuery_moreThanSixteenMiBOfIds_streamsAcrossByteBudget() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-large-ids", "{mappings:{dynamic:false}}");
      String prefix = "x".repeat(20000);
      f.upsertMany(id, 1000, i -> "{_id:'" + prefix + i + "'}");

      var deleted =
          f.docs.deleteByQuery(
              DeleteByQueryRequest.newBuilder().setIndexId(id).setMatchAll(true).build());

      assertThat(deleted.getMatchedCount()).isEqualTo(1000);
      assertThat(deleted.getProcessedCount()).isEqualTo(1000);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(0);
    }
  }

  @Test
  public void deleteByQuery_retiredLimitField_isIgnoredAndDeletesAllMatches() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-retired-limit");
      f.upsertMany(id, 201, i -> "{_id:" + i + ",title:'coffee'}");
      var oldField =
          com.google.protobuf.UnknownFieldSet.newBuilder()
              .addField(
                  7, com.google.protobuf.UnknownFieldSet.Field.newBuilder().addVarint(1).build())
              .build();
      var request =
          DeleteByQueryRequest.newBuilder()
              .setIndexId(id)
              .setMatchAll(true)
              .setUnknownFields(oldField);

      var preview = f.docs.deleteByQuery(request.clone().setDryRun(true).build());
      var deleted = f.docs.deleteByQuery(request.build());

      assertThat(preview.getMatchedCount()).isEqualTo(201);
      assertThat(preview.getProcessedCount()).isEqualTo(0);
      assertThat(deleted.getMatchedCount()).isEqualTo(201);
      assertThat(deleted.getProcessedCount()).isEqualTo(201);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(0);
    }
  }

  @Test
  public void collectDocumentIds_cancellationBeforeScan_releasesReadersForLaterDeletion()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-cancel");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      var generation =
          f.runtime.liveIndexes().getIndexById(new org.bson.types.ObjectId(id)).orElseThrow();
      try (var lease = f.runtime.ingestion().acquireStatisticsLease(generation.getGenerationId())) {
        var error =
            assertThrows(
                StatusRuntimeException.class,
                () ->
                    lease
                        .index()
                        .getReader()
                        .collectDocumentIds(
                            new BsonDocument(),
                            false,
                            true,
                            ignored -> {},
                            () -> {
                              throw Status.CANCELLED.asRuntimeException();
                            }));

        assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.CANCELLED);
      }
      assertThat(
              f.docs
                  .deleteByQuery(
                      DeleteByQueryRequest.newBuilder().setIndexId(id).setMatchAll(true).build())
                  .getProcessedCount())
          .isEqualTo(1);
    }
  }

  @Test
  public void collectDocumentIds_duringSelection_allowsConcurrentIngestion() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-concurrent");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      var generation =
          f.runtime.liveIndexes().getIndexById(new org.bson.types.ObjectId(id)).orElseThrow();
      var selected = new java.util.ArrayList<ByteString>();
      try (var lease = f.runtime.ingestion().acquireStatisticsLease(generation.getGenerationId())) {
        lease
            .index()
            .getReader()
            .collectDocumentIds(
                new BsonDocument(),
                false,
                true,
                value -> {
                  selected.add(ByteString.copyFrom(value));
                  // The RPC runs on a different worker, so holding ingestion coordination here
                  // would time out.
                  f.docs
                      .withDeadlineAfter(5, TimeUnit.SECONDS)
                      .upsert(
                          UpsertRequest.newBuilder()
                              .setIndexId(id)
                              .addDocumentsBson(bson("{_id:'later',title:'coffee'}"))
                              .build());
                },
                () -> {});
      }

      assertThat(selected).hasSize(1);
      assertThat(
              f.docs
                  .deleteByQuery(
                      DeleteByQueryRequest.newBuilder().setIndexId(id).setMatchAll(true).build())
                  .getProcessedCount())
          .isEqualTo(2);
    }
  }

  @Test
  public void deleteByQuery_rebuiltGeneration_rejectsOldFenceAndPreservesNewDocuments()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-rebuild");
      String old = f.ready(id, 1).getGenerationId();
      f.catalog.updateIndex(
          UpdateIndexRequest.newBuilder()
              .setUpdateMode(
                  com.xgen.mongot.standalone.grpc.IndexUpdateMode.INDEX_UPDATE_MODE_REBUILD_EMPTY)
              .setIndexId(id)
              .setExpectedRevision(1)
              .setDefinitionBson(bson("{mappings:{dynamic:true}}"))
              .build());
      f.ready(id, 2);
      f.upsert(id, "{_id:'new',title:'coffee'}");

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.docs.deleteByQuery(
                      DeleteByQueryRequest.newBuilder()
                          .setIndexId(id)
                          .setGenerationId(old)
                          .setMatchAll(true)
                          .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
    }
  }

  @Test
  public void deleteByQuery_authorization_requiresBothRolesAndIndexGrantForDryRun()
      throws Exception {
    var base = StandaloneConfig.development(data(), 0);
    var admin =
        new StandaloneConfig.Principal(
            "admin",
            com.xgen.mongot.standalone.catalog.LocalIndexCatalog.digest(
                "admin-token-012345678901234567890123456789"
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII)),
            java.util.Set.of(StandaloneConfig.Role.values()),
            java.util.Set.of("*"));
    var writer =
        new StandaloneConfig.Principal(
            "writer",
            com.xgen.mongot.standalone.catalog.LocalIndexCatalog.digest(
                "writer-token-012345678901234567890123456789"
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII)),
            java.util.Set.of(StandaloneConfig.Role.WRITE),
            java.util.Set.of("*"));
    var restricted =
        new StandaloneConfig.Principal(
            "restricted",
            com.xgen.mongot.standalone.catalog.LocalIndexCatalog.digest(
                "restricted-token-012345678901234567890123456789"
                    .getBytes(java.nio.charset.StandardCharsets.US_ASCII)),
            java.util.Set.of(StandaloneConfig.Role.WRITE, StandaloneConfig.Role.QUERY),
            java.util.Set.of("507f1f77bcf86cd799439011"));
    var config = withPrincipals(base, List.of(admin, writer, restricted));
    try (var f = new Fixture(config, bearer("admin-token-012345678901234567890123456789"))) {
      String id = f.create("delete-auth");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      var request =
          DeleteByQueryRequest.newBuilder()
              .setIndexId(id)
              .setMatchAll(true)
              .setDryRun(true)
              .build();
      var writerStub =
          DocumentServiceGrpc.newBlockingStub(f.channel)
              .withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      bearer("writer-token-012345678901234567890123456789")));
      var restrictedStub =
          DocumentServiceGrpc.newBlockingStub(f.channel)
              .withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      bearer("restricted-token-012345678901234567890123456789")));

      var metaWriter =
          QueryServiceGrpc.newBlockingStub(f.channel)
              .withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      bearer("writer-token-012345678901234567890123456789")));
      var metaRestricted =
          QueryServiceGrpc.newBlockingStub(f.channel)
              .withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(
                      bearer("restricted-token-012345678901234567890123456789")));
      var metaRequest = metaRequest("{index:'delete-auth',text:{path:'title',query:'coffee'}}");
      assertThat(
              assertThrows(StatusRuntimeException.class, () -> metaWriter.searchMeta(metaRequest))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.PERMISSION_DENIED);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class, () -> metaRestricted.searchMeta(metaRequest))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.PERMISSION_DENIED);

      var missingRole =
          assertThrows(StatusRuntimeException.class, () -> writerStub.deleteByQuery(request));
      var missingGrant =
          assertThrows(StatusRuntimeException.class, () -> restrictedStub.deleteByQuery(request));

      assertThat(missingRole.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
      assertThat(missingGrant.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
      assertThat(f.docs.deleteByQuery(request).getMatchedCount()).isEqualTo(1);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
    }
  }

  private static StandaloneConfig withPrincipals(
      StandaloneConfig base, List<StandaloneConfig.Principal> principals) {
    return new StandaloneConfig(
        base.dataPath(),
        base.address(),
        base.documentLimits(),
        base.maxInFlightRequests(),
        base.maxInFlightBytes(),
        base.minFreeDiskBytes(),
        base.commitInterval(),
        base.refreshInterval(),
        base.maxRpcDuration(),
        base.tls(),
        principals);
  }

  private static io.grpc.Metadata bearer(String token) {
    var headers = new io.grpc.Metadata();
    headers.put(
        io.grpc.Metadata.Key.of("authorization", io.grpc.Metadata.ASCII_STRING_MARSHALLER),
        "Bearer " + token);
    return headers;
  }

  @Test
  public void deleteByQuery_partitionedEmbedded_preservesTypedIdsAndDeletesWholeBlocks()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("delete-blocks")
                      .setType(IndexType.INDEX_TYPE_SEARCH)
                      .setDefinitionBson(
                          bson(
                              "{numPartitions:2,mappings:{dynamic:true,fields:{"
                                  + "items:{type:'embeddedDocuments',dynamic:true}}}}"))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      f.upsert(id, "{_id:1,items:[{value:'remove'},{value:'remove'}]}");
      f.upsert(id, "{_id:{$numberLong:'1'},items:[{value:'keep'}]}");
      f.upsert(id, "{_id:'1',title:'keep'}");
      f.upsert(id, "{_id:{$oid:'507f1f77bcf86cd799439011'},title:'keep'}");

      var removed =
          f.docs.deleteByQuery(
              DeleteByQueryRequest.newBuilder()
                  .setIndexId(id)
                  .setSearchQueryBson(
                      bson(
                          "{embeddedDocument:{path:'items',operator:{"
                              + "text:{path:'items.value',query:'remove'}}}}"))
                  .build());

      assertThat(removed.getMatchedCount()).isEqualTo(1);
      assertThat(removed.getProcessedCount()).isEqualTo(1);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(3);
      assertThat(f.stats(id).getLuceneDocumentCount()).isEqualTo(4);
      assertThat(
              f.docs
                  .deleteByQuery(
                      DeleteByQueryRequest.newBuilder().setIndexId(id).setMatchAll(true).build())
                  .getMatchedCount())
          .isEqualTo(3);
      assertThat(f.stats(id).getLuceneDocumentCount()).isEqualTo(0);
    }
  }

  @Test
  public void deleteByQuery_committed_survivesRestart() throws Exception {
    String id;
    try (var f = new Fixture(data())) {
      id = f.create("delete-commit");
      f.upsert(id, "{_id:'gone',title:'coffee'}");
      f.upsert(id, "{_id:'keep',title:'tea'}");

      var result =
          f.docs.deleteByQuery(
              DeleteByQueryRequest.newBuilder()
                  .setIndexId(id)
                  .setSearchQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
                  .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_COMMITTED)
                  .build());

      assertThat(result.getProcessedCount()).isEqualTo(1);
    }
    try (var reopened = new Fixture(data())) {
      reopened.ready(id, 1);
      assertThat(reopened.results(id, "coffee").getArray("results")).isEmpty();
      assertThat(reopened.results(id, "tea").getArray("results")).hasSize(1);
    }
  }

  @Test
  public void deleteByQuery_indexedWrite_refreshesBeforeSelection() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-indexed");
      f.docs.upsert(
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .addDocumentsBson(bson("{_id:'a',title:'coffee'}"))
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_INDEXED)
              .build());

      var result =
          f.docs.deleteByQuery(
              DeleteByQueryRequest.newBuilder()
                  .setIndexId(id)
                  .setSearchQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
                  .build());

      assertThat(result.getMatchedCount()).isEqualTo(1);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(0);
    }
  }

  @Test
  public void deleteByQuery_nestedUnsupportedOperator_rejectsBeforeWriting() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-invalid");
      f.upsert(id, "{_id:'a',title:'coffee'}");

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.docs.deleteByQuery(
                      DeleteByQueryRequest.newBuilder()
                          .setIndexId(id)
                          .setSearchQueryBson(
                              bson(
                                  "{compound:{filter:[{join:{localField:'title',"
                                      + "foreignField:'title',"
                                      + "operator:{exists:{path:'title'}}}}]}}"))
                          .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
      assertThat(
              f.docs
                  .deleteByQuery(
                      DeleteByQueryRequest.newBuilder().setIndexId(id).setMatchAll(true).build())
                  .getProcessedCount())
          .isEqualTo(1);
    }
  }

  @Test
  public void deleteByQuery_invalidSelectors_rejectsBeforeWriting() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-selector");
      f.upsert(id, "{_id:'a',title:'coffee'}");

      var empty =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.docs.deleteByQuery(
                      DeleteByQueryRequest.newBuilder()
                          .setIndexId(id)
                          .setSearchQueryBson(bson("{}"))
                          .build()));
      var falseAll =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.docs.deleteByQuery(
                      DeleteByQueryRequest.newBuilder().setIndexId(id).setMatchAll(false).build()));
      var incompatible =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.docs.deleteByQuery(
                      DeleteByQueryRequest.newBuilder()
                          .setIndexId(id)
                          .setVectorFilterBson(bson("{title:'coffee'}"))
                          .build()));

      assertThat(empty.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(falseAll.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(incompatible.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
    }
  }

  @Test
  public void deleteByQuery_vectorFilter_preservesNonmatchingDocuments() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("delete-vector")
                      .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                      .setDefinitionBson(
                          bson(
                              "{fields:[{type:'vector',path:'v',numDimensions:3,"
                                  + "similarity:'cosine'},{type:'filter',path:'tenant'}]}"))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      f.upsert(id, "{_id:'a',tenant:'gone',v:[1,0,0]}");
      f.upsert(id, "{_id:'b',tenant:'keep',v:[0,1,0]}");
      f.upsert(id, "{_id:'c',tenant:'gone'}");

      var result =
          f.docs.deleteByQuery(
              DeleteByQueryRequest.newBuilder()
                  .setIndexId(id)
                  .setVectorFilterBson(bson("{tenant:{$eq:'gone'}}"))
                  .build());

      assertThat(result.getMatchedCount()).isEqualTo(2);
      assertThat(result.getProcessedCount()).isEqualTo(2);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
    }
  }

  @Test
  public void deleteByQuery_staleGeneration_rejectsWithoutDeletion() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-generation");
      f.upsert(id, "{_id:'a',title:'coffee'}");

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.docs.deleteByQuery(
                      DeleteByQueryRequest.newBuilder()
                          .setIndexId(id)
                          .setMatchAll(true)
                          .setGenerationId("stale")
                          .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(io.grpc.Status.Code.FAILED_PRECONDITION);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
    }
  }

  @Test
  public void deleteByQuery_dryRunThenDelete_preservesNonmatches() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("delete-query");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'tea'}");
      var request =
          DeleteByQueryRequest.newBuilder()
              .setIndexId(id)
              .setSearchQueryBson(bson("{text:{path:'title',query:'coffee'}}"));

      var preview = f.docs.deleteByQuery(request.setDryRun(true).build());

      assertThat(preview.getMatchedCount()).isEqualTo(1);
      assertThat(preview.getProcessedCount()).isEqualTo(0);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(2);
      var deleted = f.docs.deleteByQuery(request.setDryRun(false).build());
      assertThat(deleted.getProcessedCount()).isEqualTo(1);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
      assertThat(f.docs.deleteByQuery(request.build()).getMatchedCount()).isEqualTo(0);
    }
  }

  @Test
  public void push_omittedConcern_returnsBeforeRefreshAndExplicitVisibleWaits() throws Exception {
    var defaults = StandaloneConfig.development(data(), 0);
    var config =
        new StandaloneConfig(
            defaults.dataPath(),
            defaults.address(),
            defaults.documentLimits(),
            defaults.maxInFlightRequests(),
            defaults.maxInFlightBytes(),
            defaults.minFreeDiskBytes(),
            Duration.ofHours(1),
            Duration.ofHours(1),
            defaults.maxRpcDuration(),
            defaults.tls(),
            defaults.principals());
    try (var f = new Fixture(config)) {
      String id = f.create("concerns");
      f.docs.upsert(
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .addDocumentsBson(bson("{_id:'a',title:'coffee'}"))
              .build());

      assertThat(f.results(id, "coffee").getArray("results")).isEmpty();
      f.docs.upsert(
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .addDocumentsBson(bson("{_id:'b',title:'coffee'}"))
              .build());
      assertThat(f.results(id, "coffee").getArray("results")).hasSize(2);
      f.docs.delete(
          DeleteRequest.newBuilder().setIndexId(id).addIdsBson(bson("{_id:'a'}")).build());
      assertThat(f.results(id, "coffee").getArray("results")).hasSize(2);
      f.docs.delete(
          DeleteRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .addIdsBson(bson("{_id:'b'}"))
              .build());
      assertThat(f.results(id, "coffee").getArray("results")).isEmpty();
    }
  }

  @Test
  public void push_concurrentBatches_indexesEveryDocumentInPartitionedIndex() throws Exception {
    try (var f = new Fixture(data());
        var workers = Executors.newFixedThreadPool(8)) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("concurrent")
                      .setType(IndexType.INDEX_TYPE_SEARCH)
                      .setDefinitionBson(bson("{numPartitions:2,mappings:{dynamic:true}}"))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      var requests =
          IntStream.range(0, 16)
              .mapToObj(
                  batch ->
                      UpsertRequest.newBuilder()
                          .setIndexId(id)
                          .addAllDocumentsBson(
                              IntStream.range(0, 100)
                                  .mapToObj(
                                      document ->
                                          bson(
                                              "{_id:'"
                                                  + batch
                                                  + "-"
                                                  + document
                                                  + "',title:'coffee'}"))
                                  .toList())
                          .build())
              .toList();

      var results =
          workers.invokeAll(
              requests.stream()
                  .<java.util.concurrent.Callable<Integer>>map(
                      request -> () -> f.docs.upsert(request).getIndexedCount())
                  .toList());

      assertThat(
              results.stream()
                  .map(
                      result -> {
                        try {
                          return result.get(10, TimeUnit.SECONDS);
                        } catch (Exception e) {
                          throw new AssertionError(e);
                        }
                      })
                  .toList())
          .containsExactlyElementsIn(java.util.Collections.nCopies(16, 100));
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1600);
    }
  }

  @Test
  public void getIndexStats_emptyAndMutations_reportsLiveDocumentsAndOptionalAverages()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("stats");

      var empty = f.stats(id);
      assertThat(empty.getDocumentCount()).isEqualTo(0);
      assertThat(empty.hasAverageIndexBytesPerDocument()).isFalse();
      assertThat(empty.hasAverageDirectoryBytesPerDocument()).isFalse();
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'tea'}");
      f.upsert(id, "{_id:'a',title:'replacement'}");
      var two = f.stats(id);

      assertThat(two.getDocumentCount()).isEqualTo(2);
      assertThat(two.getLuceneDocumentCount()).isEqualTo(2);
      assertThat(two.getIndexSizeBytes()).isGreaterThan(0);
      assertThat(two.getAverageIndexBytesPerDocument()).isEqualTo(two.getIndexSizeBytes() / 2.0);
      assertThat(two.getDirectorySizeBytes().hasValue()).isTrue();
      assertThat(two.getMemory().getAccountedWriterBufferHeapBytes().hasValue()).isTrue();
      f.docs.delete(
          DeleteRequest.newBuilder()
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .setIndexId(id)
              .addIdsBson(bson("{_id:'b'}"))
              .build());
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(1);
    }
  }

  @Test
  public void getIndexFieldStats_partitionedEmbeddedMixedTypes_reconcilesLedgerAndPreservesPages()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("field-stats")
                      .setType(IndexType.INDEX_TYPE_SEARCH)
                      .setDefinitionBson(
                          bson(
                              """
                              {numPartitions:2,mappings:{dynamic:true,fields:{
                                unused:{type:'number'},
                                items:{type:'embeddedDocuments',dynamic:true}
                              }}}
                              """))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      f.upsert(id, "{_id:'a',mixed:17,items:[{value:'one'},{value:'two'}]}");
      f.upsert(id, "{_id:'b',mixed:'seventeen',items:[{value:'three'}]}");

      var full = f.fieldStats(id, 100);

      assertThat(full.getIndexStats().getDocumentCount()).isEqualTo(2);
      assertThat(full.getIndexStats().getLuceneDocumentCount()).isEqualTo(5);
      assertThat(
              full.getTotalAttributedDiskBytes()
                  + full.getSharedDiskBytes()
                  + full.getUnattributedDiskBytes())
          .isEqualTo(full.getIndexStats().getIndexSizeBytes());
      assertThat(
              full.getFieldsList().stream()
                  .mapToLong(field -> field.getAttributedDiskBytes().getValue())
                  .sum())
          .isEqualTo(full.getTotalAttributedDiskBytes());
      var mixed =
          full.getFieldsList().stream()
              .filter(field -> field.getPath().equals("mixed"))
              .findFirst()
              .orElseThrow();
      assertThat(mixed.getRepresentationsList().stream().map(rep -> rep.getMappingType()).toList())
          .containsAtLeast("number", "string");
      var unused =
          full.getFieldsList().stream()
              .filter(field -> field.getPath().equals("unused"))
              .findFirst()
              .orElseThrow();
      assertThat(unused.getConfigured()).isTrue();
      assertThat(unused.getObserved()).isFalse();
      assertThat(unused.getAttributedDiskBytes().getValue()).isEqualTo(0);
      var first = f.fieldStats(id, 1);
      assertThat(first.getFieldsCount()).isEqualTo(1);
      assertThat(first.getNextPageToken()).isNotEmpty();
      f.upsert(id, "{_id:'c',newField:'after snapshot'}");
      var second =
          f.catalog.getIndexFieldStats(
              GetIndexFieldStatsRequest.newBuilder()
                  .setIndexId(id)
                  .setPageSize(1)
                  .setPageToken(first.getNextPageToken())
                  .build());
      assertThat(second.getIndexStats().getSnapshotId())
          .isEqualTo(first.getIndexStats().getSnapshotId());
      assertThat(second.getIndexStats().getDocumentCount()).isEqualTo(2);
      assertThat(f.stats(id).getDocumentCount()).isEqualTo(3);
      var selected =
          f.catalog.getIndexFieldStats(
              GetIndexFieldStatsRequest.newBuilder().setIndexId(id).addPaths("mixed").build());
      assertThat(selected.getFieldsCount()).isEqualTo(1);
      assertThat(selected.getTotalAttributedDiskBytes())
          .isEqualTo(full.getTotalAttributedDiskBytes());
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.catalog.getIndexFieldStats(
                              GetIndexFieldStatsRequest.newBuilder()
                                  .setIndexId(id)
                                  .setPageSize(2)
                                  .setPageToken(first.getNextPageToken())
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }
  }

  @Test
  public void getIndexStats_nestedVectors_excludesChildDocumentsFromSourceCount() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("nested-vector-stats")
                      .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                      .setDefinitionBson(
                          bson(
                              """
                              {numPartitions:2,nestedRoot:'sections',fields:[
                                {type:'vector',path:'sections.embedding',numDimensions:3,
                                 similarity:'euclidean'}]}
                              """))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      f.upsert(id, "{_id:'a',sections:[{embedding:[1,0,0]},{embedding:[0,1,0]}]}");
      f.upsert(id, "{_id:'b',sections:[{embedding:[0,0,1]}]}");

      var fields = f.fieldStats(id, 100);

      assertThat(fields.getIndexStats().getDocumentCount()).isEqualTo(2);
      assertThat(fields.getIndexStats().getLuceneDocumentCount()).isEqualTo(5);
      assertThat(fields.getFieldsList().stream().map(field -> field.getPath()).toList())
          .contains("sections.embedding");
    }
  }

  @Test
  public void getIndexStats_invalidTargetsAndTokens_returnsGrpcErrors() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("stats-errors");

      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.catalog.getIndexStats(
                              GetIndexStatsRequest.newBuilder().setIndexId("bad").build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.catalog.getIndexStats(
                              GetIndexStatsRequest.newBuilder()
                                  .setIndexId(id)
                                  .setGenerationId("stale")
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.FAILED_PRECONDITION);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.catalog.getIndexFieldStats(
                              GetIndexFieldStatsRequest.newBuilder()
                                  .setIndexId(id)
                                  .setPageSize(501)
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.catalog.getIndexFieldStats(
                              GetIndexFieldStatsRequest.newBuilder()
                                  .setIndexId(id)
                                  .setPageToken("invalid")
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.catalog.getIndexFieldStats(
                              GetIndexFieldStatsRequest.newBuilder()
                                  .setIndexId(id)
                                  .setPageToken("00000000-0000-0000-0000-000000000000")
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.FAILED_PRECONDITION);
    }
  }

  @Test
  public void getIndexMappings_mixedNestedFields_canCreateAndQueryStaticIndex() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("dynamic")
                      .setType(IndexType.INDEX_TYPE_SEARCH)
                      .setDefinitionBson(
                          bson(
                              """
                              {analyzer:'lucene.standard', numPartitions:2, storedSource:true,
                               mappings:{dynamic:true, fields:{
                                 title:{type:'string', analyzer:'lucene.keyword',
                                   multi:{simple:{type:'string', analyzer:'lucene.simple'}}},
                                 unused:{type:'number'},
                                 blocked:{type:'document', dynamic:false,
                                   fields:{kept:{type:'boolean'}}},
                                 items:{type:'embeddedDocuments', dynamic:true}
                               }}}
                              """))
                      .build())
              .getIndexId();
      var ready = f.ready(id, 1);
      f.upsert(
          id,
          """
          {_id:'a', title:'coffee', mixed:42, nested:{value:'tea'},
           items:[{score:1, detail:{text:'embedded'}}], blocked:{secret:'hidden', kept:true},
           numbers:[1, 2.5], date:{$date:'2026-01-01T00:00:00Z'},
           objectId:{$oid:'507f1f77bcf86cd799439011'},
           uuid:{$binary:{base64:'AAAAAAAAAAAAAAAAAAAAAA==', subType:'04'}}, flag:true}
          """);
      f.upsert(
          id,
          "{_id:'b', title:'tea', mixed:'forty two', nested:'also a scalar',"
              + " items:[{score:'high'}]}");

      var exported =
          f.catalog.getIndexMappings(
              GetIndexMappingsRequest.newBuilder()
                  .setIndexId(id)
                  .setGenerationId(ready.getGenerationId())
                  .build());

      assertThat(exported.getGenerationId()).isEqualTo(ready.getGenerationId());
      assertThat(exported.getActiveRevision()).isEqualTo(1);
      var mapping = BsonDocument.parse(exported.getMappingsJson());
      var fields = mapping.getDocument("fields");
      assertThat(mapping.getBoolean("dynamic").getValue()).isFalse();
      assertThat(
              fields.getArray("mixed").stream()
                  .map(v -> v.asDocument().getString("type").getValue())
                  .toList())
          .containsExactly("number", "string");
      assertThat(
              fields.getArray("nested").stream()
                  .map(v -> v.asDocument().getString("type").getValue())
                  .toList())
          .containsExactly("document", "string");
      assertThat(fields.getDocument("title").getString("analyzer").getValue())
          .isEqualTo("lucene.keyword");
      assertThat(fields.getDocument("title").getDocument("multi").containsKey("simple")).isTrue();
      assertThat(fields.getDocument("unused").getString("type").getValue()).isEqualTo("number");
      assertThat(fields.getDocument("blocked").getDocument("fields").keySet())
          .containsExactly("kept");
      assertThat(fields.getDocument("items").getBoolean("dynamic").getValue()).isFalse();
      assertThat(fields.getDocument("items").getDocument("fields").getArray("score")).hasSize(2);
      assertThat(fields.getDocument("date").getString("type").getValue()).isEqualTo("date");
      assertThat(fields.getDocument("objectId").getString("type").getValue()).isEqualTo("objectId");
      assertThat(fields.getDocument("uuid").getString("type").getValue()).isEqualTo("uuid");
      assertThat(fields.getDocument("flag").getString("type").getValue()).isEqualTo("boolean");
      var definition = BsonDocument.parse(exported.getDefinitionJson());
      assertThat(definition.getDocument("mappings")).isEqualTo(mapping);
      assertThat(definition.getBoolean("storedSource").getValue()).isTrue();
      String staticId =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("static")
                      .setType(IndexType.INDEX_TYPE_SEARCH)
                      .setDefinitionBson(bson(exported.getDefinitionJson()))
                      .build())
              .getIndexId();
      f.ready(staticId, 1);
      f.upsert(
          staticId,
          "{_id:'a', title:'coffee', mixed:42, nested:{value:'tea'}, items:[{score:1}],"
              + " unexpected:'ignored'}");
      f.upsert(
          staticId,
          "{_id:'b', title:'tea', mixed:'forty two', nested:'also a scalar',"
              + " items:[{score:'high'}]}");

      assertThat(f.results(staticId, "coffee").getArray("results")).hasSize(1);
      assertThat(f.query(staticId, "{equals:{path:'mixed', value:42}}").getArray("results"))
          .hasSize(1);
      assertThat(f.query(staticId, "{text:{path:'mixed', query:'forty'}}").getArray("results"))
          .hasSize(1);
      assertThat(f.query(staticId, "{text:{path:'nested.value', query:'tea'}}").getArray("results"))
          .hasSize(1);
      assertThat(
              f.query(
                      staticId,
                      """
                      {embeddedDocument:{path:'items',
                        operator:{text:{path:'items.score',query:'high'}}}}
                      """)
                  .getArray("results"))
          .hasSize(1);
      assertThat(
              f.catalog
                  .getIndexMappings(
                      GetIndexMappingsRequest.newBuilder().setIndexId(staticId).build())
                  .getMappingsJson())
          .doesNotContain("unexpected");
    }
  }

  @Test
  public void getIndexMappings_customTypeSet_preservesDynamicOptionsInStaticIndex()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("type-set")
                      .setType(IndexType.INDEX_TYPE_SEARCH)
                      .setDefinitionBson(
                          bson(
                              """
                              {analyzers:[{name:'casefold',tokenizer:{type:'keyword'},
                                tokenFilters:[{type:'lowercase'}]}],
                               typeSets:[{name:'sample',types:[
                                 {type:'string',analyzer:'casefold'},
                                 {type:'number',representation:'int64'},
                                 {type:'token',normalizer:'lowercase'},
                                 {type:'autocomplete',minGrams:2,maxGrams:6},
                                 {type:'geo',indexShapes:true}]}],
                               mappings:{dynamic:{typeSet:'sample'}}}
                              """))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      f.upsert(
          id,
          "{_id:'one', object:{label:'COFFEE',amount:7},"
              + " location:{type:'Point',coordinates:[1.0,2.0]}}");

      var exported =
          f.catalog.getIndexMappings(GetIndexMappingsRequest.newBuilder().setIndexId(id).build());

      var definition = BsonDocument.parse(exported.getDefinitionJson());
      assertThat(definition.getArray("analyzers").get(0).asDocument().getString("name").getValue())
          .isEqualTo("casefold");
      var fields = definition.getDocument("mappings").getDocument("fields");
      var object = fields.getDocument("object");
      assertThat(object.getBoolean("dynamic").getValue()).isFalse();
      assertThat(
              object.getDocument("fields").getArray("label").stream()
                  .map(v -> v.asDocument().getString("type").getValue())
                  .toList())
          .containsExactly("autocomplete", "string", "token");
      assertThat(
              object
                  .getDocument("fields")
                  .getDocument("amount")
                  .getString("representation")
                  .getValue())
          .isEqualTo("int64");
      assertThat(
              fields.getArray("location").stream()
                  .map(v -> v.asDocument().getString("type").getValue())
                  .toList())
          .containsExactly("document", "geo");
      String staticId =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("static-type-set")
                      .setType(IndexType.INDEX_TYPE_SEARCH)
                      .setDefinitionBson(bson(exported.getDefinitionJson()))
                      .build())
              .getIndexId();
      f.ready(staticId, 1);
      f.upsert(
          staticId,
          "{_id:'one', object:{label:'COFFEE',amount:7},"
              + " location:{type:'Point',coordinates:[1.0,2.0]}}");

      assertThat(
              f.query(staticId, "{text:{path:'object.label',query:'coffee'}}").getArray("results"))
          .hasSize(1);
      assertThat(
              f.query(staticId, "{equals:{path:'object.label',value:'coffee'}}")
                  .getArray("results"))
          .hasSize(1);
      assertThat(
              f.query(staticId, "{autocomplete:{path:'object.label',query:'cof'}}")
                  .getArray("results"))
          .hasSize(1);
      assertThat(f.query(staticId, "{equals:{path:'object.amount',value:7}}").getArray("results"))
          .hasSize(1);
    }
  }

  @Test
  public void search_vectorTypeSet_bindsValidBinaryValuesPerPathAndRecoversAfterRestart()
      throws Exception {
    Similarity.load();
    Path directory = data();
    String id;
    String three = bsonFloatVector(1, 0, 0);
    String eight = bsonFloatVector(1, 0, 0, 0, 0, 0, 0, 0);
    String query = exactVectorQuery("nested.v", "[1,0,0]");
    String fixedQuery = exactVectorQuery("fixed.v", "[1,0,0,0,0,0,0,0]");
    String definition =
        """
        {numPartitions:2, mappings:{dynamic:{typeSet:'learn'},fields:{
           fixed:{type:'document',dynamic:{typeSet:'fixed'}},
           bits:{type:'document',dynamic:{typeSet:'bits'}},
           inside:{type:'embeddedDocuments',dynamic:{typeSet:'learn'},fields:{tag:{type:'token'}}},
           staticVector:{type:'vector',similarity:'cosine',numDimensions:3}}},
         typeSets:[{name:'learn',types:[{type:'vector',similarity:'cosine',quantization:'scalar'}]},
           {name:'fixed',types:[{type:'vector',similarity:'euclidean',quantization:'binary',
            numDimensions:8}]},
           {name:'bits',types:[{type:'vector',similarity:'euclidean'}]}]}
        """;
    try (var f = new Fixture(directory)) {
      id = f.create("discovery", definition);
      assertThat(f.query(id, fixedQuery).getArray("results")).isEmpty();
      // One complete float32 and one trailing byte must not bind the field to one dimension.
      f.upsert(id, "{_id:0,nested:{v:BinData(9,'JwAAAIA/eA==')}}");
      // A nonzero padding byte is invalid for float32 even when its three low bits are zero.
      f.upsert(id, "{_id:-1,nested:{v:BinData(9,'JwgAAIA/')}}");
      f.upsert(
          id, "{_id:1,nested:{v:[0.0,1.0]},other:BinData(0,'AAAA'),staticVector:[1.0,0.0,0.0]}");
      f.upsert(
          id,
          "{_id:2,nested:{v:"
              + bsonFloatVector(0, 0)
              + "},fixed:{v:"
              + three
              + "},'fixed.alias':"
              + three
              + ",inside:[{tag:'keep',v:"
              + three
              + "}]}");
      assertThat(f.query(id, query).getArray("results")).isEmpty();
      f.upsert(
          id,
          "{_id:3,nested:{v:"
              + three
              + "},other:"
              + eight
              + ",fixed:{v:"
              + eight
              + "},bits:{v:BinData(9,'EAD/')},ignored:["
              + three
              + "]}");
      f.upsert(id, "{_id:4,nested:{v:" + eight + "},fixed:{v:[1,0,0,0,0,0,0,0]}}");

      assertThat(f.query(id, query).getArray("results")).hasSize(1);
      assertThat(f.query(id, exactVectorQuery("staticVector", "[1,0,0]")).getArray("results"))
          .hasSize(1);
      assertThat(f.query(id, fixedQuery).getArray("results")).hasSize(1);
      var fields =
          BsonDocument.parse(
                  f.catalog
                      .getIndexMappings(GetIndexMappingsRequest.newBuilder().setIndexId(id).build())
                      .getMappingsJson())
              .getDocument("fields");
      var revision =
          f.catalog.updateIndex(
              UpdateIndexRequest.newBuilder()
                  .setIndexId(id)
                  .setExpectedRevision(1)
                  .setDefinitionBson(
                      bson(
                          definition.replace(
                              "{numPartitions:",
                              "{searchAnalyzer:'lucene.keyword',numPartitions:")))
                  .build());
      assertThat(revision.getActiveRevision()).isEqualTo(2);
      assertThat(f.query(id, query).getArray("results")).hasSize(1);
      assertThat(fields.getDocument("ignored").getString("type").getValue()).isEqualTo("document");
      assertThat(fields.getDocument("fixed").getDocument("fields").containsKey("alias")).isFalse();
      var inside = fields.getDocument("inside").getDocument("fields");
      assertThat(inside.keySet()).containsExactly("tag", "v");
      assertThat(inside.getDocument("v").getString("type").getValue()).isEqualTo("document");
      assertThat(
              fields
                  .getDocument("bits")
                  .getDocument("fields")
                  .getDocument("v")
                  .getInt32("numDimensions")
                  .getValue())
          .isEqualTo(8);
      assertThat(fields.getDocument("other").getInt32("numDimensions").getValue()).isEqualTo(8);
      assertThat(fields.getDocument("nested").getDocument("fields").getDocument("v"))
          .isEqualTo(
              BsonDocument.parse(
                  "{type:'vector',similarity:'cosine',quantization:'scalar',"
                      + "numDimensions:3,bsonVectorOnly:true}"));
    }

    try (var f = new Fixture(directory)) {
      f.ready(id, 2);
      f.upsert(id, "{_id:5,nested:{v:" + eight + "}}");
      assertThat(f.query(id, query).getArray("results")).hasSize(1);
      assertThat(
              assertThrows(
                  StatusRuntimeException.class,
                  () -> f.query(id, exactVectorQuery("nested.v", "[1,0]"))))
          .hasMessageThat()
          .contains("indexed with 3 dimensions");
    }
  }

  @Test
  public void upsert_nestedValueAliasingDottedStaticMapping_preservesConfiguredVectorSchema()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "dotted-vector",
              """
              {mappings:{dynamic:{typeSet:'learn'},fields:{
                  'group.v':{type:'vector',numDimensions:3,similarity:'euclidean'}}},
               typeSets:[{name:'learn',types:[{type:'vector',similarity:'euclidean'}]}]}
              """);
      f.upsert(id, "{_id:1,group:{v:" + bsonFloatVector(1, 0) + "}}");

      f.upsert(id, "{_id:2,'group.v':" + bsonFloatVector(1, 0, 0) + "}");

      assertThat(f.query(id, exactVectorQuery("group.v", "[1,0,0]")).getArray("results"))
          .hasSize(1);
    }
  }

  @Test
  public void getIndexMappings_staticAndDynamicVectorAlias_preservesBothCompatibleValues()
      throws Exception {
    Similarity.load();
    String schema =
        """
        {mappings:{dynamic:{typeSet:'v'},fields:{
          'a.b':{type:'vector',numDimensions:2,similarity:'euclidean'}}},
         typeSets:[{name:'v',types:[{type:'vector',similarity:'euclidean'}]}]}
        """;
    String vector = bsonFloatVector(1, 0);
    try (var f = new Fixture(data())) {
      assertReplayQueries(
          f,
          "static-and-dynamic",
          schema,
          List.of("{_id:1,a:{b:" + vector + "}}", "{_id:2,'a.b':" + vector + "}"),
          Map.of(exactVectorQuery("a.b", "[1,0]"), 2));
    }
  }

  @Test
  public void getIndexMappings_vectorAndNullArray_preservesBothQueries() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      assertReplayQueries(
          f,
          "null-array",
          MIXED_VECTOR_MAPPING.replace("{type:'string'},", ""),
          List.of("{_id:1,v:[null]}", "{_id:2,v:" + bsonFloatVector(1, 0) + "}"),
          Map.of("{equals:{path:'v',value:null}}", 1, exactVectorQuery("v", "[1,0]"), 1));
    }
  }

  @Test
  public void getIndexMappings_emptyKeyVector_preservesVectorQuery() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      assertReplayQueries(
          f,
          "empty-vector",
          MIXED_VECTOR_MAPPING,
          List.of("{_id:1,'':" + bsonFloatVector(1, 0) + "}"),
          Map.of(exactVectorQuery("", "[1,0]"), 1));
    }
  }

  @Test
  public void getIndexMappings_tokenAlias_preservesFacetBuckets() throws Exception {
    try (var f = new Fixture(data())) {
      String original =
          f.create("original", ALIAS_TYPE_SETS.formatted("{type:'token'}", "{type:'string'}"));
      var docs = List.of("{_id:1,'a.b':'snow'}", "{_id:2,a:{b:'other'}}");
      for (String doc : docs) {
        f.upsert(original, doc);
      }
      String replay = f.create("replay", exportMappings(f, original).getDefinitionJson());
      for (String doc : docs) {
        f.upsert(replay, doc);
      }
      String query = "{index:'%s',facet:{facets:{terms:{type:'string',path:'a.b'}}}}";
      var before = metadata(f.queries.searchMeta(metaRequest(query.formatted("original"))));
      var after = metadata(f.queries.searchMeta(metaRequest(query.formatted("replay"))));
      assertThat(before.getDocument("facet").getDocument("terms").getArray("buckets")).hasSize(1);
      assertThat(after).isEqualTo(before);
    }
  }

  @Test
  public void getIndexMappings_vectorTypeSet_exportedDefinitionReproducesSearchResults()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var dynamic =
          f.create(
              "discovered-vectors",
              """
              {mappings:{dynamic:{typeSet:'binary'},fields:{
                    scalar:{type:'document',dynamic:{typeSet:'scalar'}},
                    plain:{type:'document',dynamic:{typeSet:'plain'}}}},
               typeSets:[{name:'binary',types:[{type:'vector',similarity:'euclidean',
                          quantization:'binary'}]},
                         {name:'scalar',types:[{type:'vector',similarity:'euclidean',
                           quantization:'scalar'}]},
                         {name:'plain',types:[{type:'vector',similarity:'euclidean'}]}]}
              """);
      var floats = bsonFloatVector(1, 0, 0, 0, 0, 0, 0, 0);
      String packedBits = "BinData(9,'EAD/')";
      String document =
          "{_id:7,v:" + floats + ",scalar:{v:" + floats + "},plain:{v:" + packedBits + "}}";
      // A length of three cannot bind a binary-quantized field.
      f.upsert(dynamic, "{_id:1,v:" + bsonFloatVector(1, 2, 3) + "}");
      f.upsert(dynamic, document);
      var exported =
          f.catalog.getIndexMappings(
              GetIndexMappingsRequest.newBuilder().setIndexId(dynamic).build());

      var fixed = f.create("exported-vectors", exported.getDefinitionJson());
      f.upsert(fixed, document);

      String queryVector = "[1,0,0,0,0,0,0,0]";
      assertSameSingleHit(f, fixed, dynamic, exactVectorQuery("v", queryVector));
      assertSameSingleHit(
          f,
          fixed,
          dynamic,
          "{vectorSearch:{path:'v',queryVector:" + queryVector + ",numCandidates:16,limit:1}}");
      assertSameSingleHit(f, fixed, dynamic, exactVectorQuery("scalar.v", queryVector));
      assertSameSingleHit(f, fixed, dynamic, exactVectorQuery("plain.v", packedBits));
    }
  }

  @Test
  public void getIndexMappings_vectorUnderLiteralDottedDocument_retainsConfiguredParent()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String dynamic =
          f.create(
              "dotted-parent",
              """
              {mappings:{dynamic:false,fields:{'a.b':{type:'document',dynamic:{typeSet:'learn'}}}},
               typeSets:[{name:'learn',types:[{type:'vector',similarity:'euclidean'}]}]}
              """);
      String document = "{_id:1,'a.b':{v:" + bsonFloatVector(1, 0) + "}}";
      f.upsert(dynamic, document);
      var exported =
          f.catalog.getIndexMappings(
              GetIndexMappingsRequest.newBuilder().setIndexId(dynamic).build());
      var fixed = f.create("static-dotted-parent", exported.getDefinitionJson());
      f.upsert(fixed, document);

      assertSameSingleHit(f, fixed, dynamic, exactVectorQuery("a.b.v", "[1,0]"));
    }
  }

  @Test
  public void getIndexMappings_literalAndNestedVectors_preservesBothBsonPathsAfterRestart()
      throws Exception {
    Similarity.load();
    var directory = data();
    String definition =
        "{mappings:{dynamic:{typeSet:'v'}},"
            + "typeSets:[{name:'v',types:[{type:'vector',similarity:'euclidean'}]}]}";
    String vector = bsonFloatVector(1, 0);
    String literal = "{_id:1,'a.b':" + vector + "}";
    String nested = "{_id:2,a:{b:" + vector + "}}";
    String numeric = "{_id:3,'a.b':[1,0]}";
    String id;
    try (var f = new Fixture(directory)) {
      id = f.create("shapes", definition);
      f.upsert(id, literal);
      var literalExport =
          f.catalog.getIndexMappings(GetIndexMappingsRequest.newBuilder().setIndexId(id).build());
      var fields = BsonDocument.parse(literalExport.getMappingsJson()).getDocument("fields");
      assertThat(fields.keySet()).containsExactly("_id", "a.b");
      f.upsert(id, nested);
      f.upsert(id, numeric);
    }
    try (var f = new Fixture(directory)) {
      f.ready(id, 1);
      var exported =
          f.catalog.getIndexMappings(GetIndexMappingsRequest.newBuilder().setIndexId(id).build());
      var fixed = f.create("static-shapes", exported.getDefinitionJson());
      f.upsert(fixed, literal);
      f.upsert(fixed, nested);
      f.upsert(fixed, numeric);
      String query = exactVectorQuery("a.b", "[1,0]");
      var hits = f.query(id, query).getArray("results");
      assertThat(hits).hasSize(2);
      assertThat(f.query(fixed, query).getArray("results")).containsExactlyElementsIn(hits);
      var ordinary =
          f.create(
              "ordinary",
              "{mappings:{dynamic:false,fields:{'a.b':{type:'vector',"
                  + "numDimensions:2,similarity:'euclidean'}}}}");
      f.upsert(ordinary, numeric);
      assertThat(f.query(ordinary, query).getArray("results")).hasSize(1);
    }
  }

  @Test
  public void upsert_firstVectorWithAnalyzedText_preservesAllTokensAndStoredValues()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "with-text",
              "{mappings:{dynamic:{typeSet:'v'}},typeSets:[{name:'v',types:["
                  + "{type:'string',store:true},{type:'vector',similarity:'euclidean'}]}]}");
      f.upsert(
          id,
          "{_id:1,v:"
              + bsonFloatVector(1, 0)
              + ",text:['winter snow','blue jay'],other:'sugar maple'}");
      assertThat(f.query(id, "{phrase:{path:'text',query:'blue jay'}}").getArray("results"))
          .hasSize(1);
      assertThat(f.query(id, "{phrase:{path:'other',query:'sugar maple'}}").getArray("results"))
          .hasSize(1);
      assertThat(f.query(id, exactVectorQuery("v", "[1,0]")).getArray("results")).hasSize(1);
    }
  }

  @Test
  public void getIndexMappings_literalTokenAndNestedText_preservesBothSearches() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "alias",
              "{mappings:{dynamic:false,fields:{a:{type:'document',dynamic:true},"
                  + "'a.b':{type:'token'}}}}");
      String document = "{_id:1,a:{b:'snow'},'a.b':'other'}";
      f.upsert(id, document);
      var exported =
          f.catalog.getIndexMappings(GetIndexMappingsRequest.newBuilder().setIndexId(id).build());
      var fixed = f.create("static-alias", exported.getDefinitionJson());
      f.upsert(fixed, document);
      assertSameSingleHit(f, fixed, id, "{text:{path:'a.b',query:'snow'}}");
      assertSameSingleHit(f, fixed, id, "{equals:{path:'a.b',value:'other'}}");
    }
  }

  @Test
  public void query_unboundVectorOnSparseShard_returnsEmptyUntilFirstWrite() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String definition =
          "{mappings:{dynamic:{typeSet:'v'}},"
              + "typeSets:[{name:'v',types:[{type:'vector',similarity:'euclidean'}]}]}";
      String full = f.create("full", definition);
      String sparse = f.create("sparse", definition);
      f.upsert(full, "{_id:1,v:" + bsonFloatVector(1, 0) + "}");
      f.upsert(sparse, "{_id:2,other:" + bsonFloatVector(1, 0) + "}");
      String exact = exactVectorQuery("v", "[1,0]");
      String ann = "{vectorSearch:{path:'v',queryVector:[1,0],numCandidates:8,limit:2}}";
      assertThat(f.query(full, exact).getArray("results")).hasSize(1);
      assertThat(f.query(sparse, exact).getArray("results")).isEmpty();
      assertThat(f.query(full, ann).getArray("results")).hasSize(1);
      assertThat(f.query(sparse, ann).getArray("results")).isEmpty();
      String stream = "{vectorSearch:{path:'v',queryVector:[1,0],numCandidates:8,stream:true}}";
      assertThat(f.query(full, stream).getArray("results")).hasSize(1);
      assertThat(f.query(sparse, stream).getArray("results")).isEmpty();
      f.upsert(sparse, "{_id:3,v:" + bsonFloatVector(1, 0, 0) + "}");
      assertThat(f.query(sparse, exactVectorQuery("v", "[1,0,0]")).getArray("results")).hasSize(1);
      assertThat(assertThrows(StatusRuntimeException.class, () -> f.query(sparse, exact)))
          .hasMessageThat()
          .contains("3 dimensions");
    }
  }

  private static final String MIXED_VECTOR_MAPPING =
      "{numPartitions:2,mappings:{dynamic:{typeSet:'v'}},typeSets:[{name:'v',types:["
          + "{type:'string'},{type:'vector',similarity:'euclidean'}]}]}";

  private static GetIndexMappingsResponse exportMappings(Fixture f, String id) {
    return f.catalog.getIndexMappings(GetIndexMappingsRequest.newBuilder().setIndexId(id).build());
  }

  @Test
  public void getIndexMappings_mixedLiteralKey_preservesTextAndVectorHits() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var id = f.create("mixed-literal", MIXED_VECTOR_MAPPING);
      var vector = "{_id:1,'a.b':" + bsonFloatVector(1, 0) + "}";
      var text = "{_id:2,'a.b':'snow'}";
      f.upsert(id, vector);
      f.upsert(id, text);
      var fixed = f.create("fixed-mixed", exportMappings(f, id).getDefinitionJson());
      f.upsert(fixed, vector);
      f.upsert(fixed, text);

      assertSameSingleHit(f, fixed, id, "{text:{path:'a.b',query:'snow'}}");
      assertSameSingleHit(f, fixed, id, exactVectorQuery("a.b", "[1,0]"));
    }
  }

  @Test
  public void getIndexMappings_scalarAndVectorOnDifferentSpellings_preservesBothQueries()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var id = f.create("typed-aliases", MIXED_VECTOR_MAPPING);
      String literal = "{_id:1,'a.b':'snow'}";
      String nested = "{_id:2,a:{b:" + bsonFloatVector(1, 0) + "}}";
      f.upsert(id, literal);
      f.upsert(id, nested);

      var fixed = f.create("typed-static", exportMappings(f, id).getDefinitionJson());
      f.upsert(fixed, literal);
      f.upsert(fixed, nested);

      assertSameSingleHit(f, fixed, id, exactVectorQuery("a.b", "[1,0]"));
      assertSameSingleHit(f, fixed, id, "{text:{path:'a.b',query:'snow'}}");
    }
  }

  @Test
  public void getIndexMappings_keywordAndVectorAliases_preserveAnalysisInEitherOrder()
      throws Exception {
    Similarity.load();
    String mapping =
        MIXED_VECTOR_MAPPING.replace("type:'string'", "type:'string',analyzer:'lucene.keyword'");
    try (var f = new Fixture(data())) {
      assertReplayQueries(
          f,
          "keyword-literal",
          mapping,
          List.of("{_id:1,'a.b':'Snow Day'}", "{_id:2,a:{b:" + bsonFloatVector(1, 0) + "}}"),
          Map.of(
              "{text:{path:'a.b',query:'snow'}}",
              0,
              "{text:{path:'a.b',query:'Snow Day'}}",
              1,
              exactVectorQuery("a.b", "[1,0]"),
              1));
      assertReplayQueries(
          f,
          "keyword-nested",
          mapping,
          List.of("{_id:1,'a.b':" + bsonFloatVector(1, 0) + "}", "{_id:2,a:{b:'Snow Day'}}"),
          Map.of(
              "{text:{path:'a.b',query:'snow'}}",
              0,
              "{text:{path:'a.b',query:'Snow Day'}}",
              1,
              exactVectorQuery("a.b", "[1,0]"),
              1));
    }
  }

  @Test
  public void getIndexMappings_conflictingDynamicAnalyzers_preservesEffectiveAnalyzer()
      throws Exception {
    try (var f = new Fixture(data())) {
      assertReplayQueries(
          f,
          "analyzer",
          """
          {mappings:{dynamic:{typeSet:'root'},
                     fields:{a:{type:'document',dynamic:{typeSet:'nested'}}}},
           typeSets:[{name:'root',types:[{type:'string',analyzer:'lucene.keyword'},
                                         {type:'vector',similarity:'euclidean'}]},
                     {name:'nested',types:[{type:'string',analyzer:'lucene.standard',
                                          searchAnalyzer:'lucene.whitespace'}]}]}
          """,
          List.of("{_id:1,'a.b':'Snow Day'}", "{_id:2,a:{b:'Snow Day'}}"),
          Map.of("{text:{path:'a.b',query:'snow'}}", 2, "{text:{path:'a.b',query:'Snow Day'}}", 0));
    }
  }

  @Test
  public void getIndexMappings_aliasedEmbeddedAutocomplete_preservesBothQueries() throws Exception {
    var dir = data();
    String original;
    String replay;
    var queries =
        List.of(
            "{embeddedDocument:{path:'a.b',operator:{autocomplete:{path:'a.b.left',query:'sno'}}}}",
            "{embeddedDocument:{path:'a.b',operator:{autocomplete:"
                + "{path:'a.b.right',query:'rai'}}}}");
    try (var f = new Fixture(dir)) {
      original =
          f.create(
              "embedded-autocomplete",
              """
              {mappings:{dynamic:false,fields:{
                 'a.b':{type:'embeddedDocuments',dynamic:{typeSet:'c'}},
               a:{type:'document',fields:{b:{type:'embeddedDocuments',dynamic:{typeSet:'c'}}}}}},
               typeSets:[{name:'c',types:[{type:'autocomplete',minGrams:2,maxGrams:8}]}]}
              """);
      var docs = List.of("{_id:1,'a.b':[{left:'snow'}]}", "{_id:2,a:{b:[{right:'rain'}]}}");
      for (String doc : docs) {
        f.upsert(original, doc);
      }
      replay = f.create("replayed", exportMappings(f, original).getDefinitionJson());
      for (String doc : docs) {
        f.upsert(replay, doc);
      }
    }
    try (var f = new Fixture(dir)) {
      f.ready(original, 1);
      f.ready(replay, 1);
      for (String query : queries) {
        assertSameSingleHit(f, replay, original, query);
      }
    }
  }

  @Test
  public void getIndexMappings_skippedVectorAndNullAlias_preservesFieldPresence() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String v = bsonFloatVector(1, 0);
      assertReplayQueries(
          f,
          "duplicate",
          MIXED_VECTOR_MAPPING,
          List.of("{_id:1,'a.b':" + v + ",a:{b:" + v + "}}"),
          Map.of("{exists:{path:'a'}}", 1, exactVectorQuery("a.b", "[1,0]"), 1));
      assertReplayQueries(
          f,
          "null-alias",
          MIXED_VECTOR_MAPPING,
          List.of("{_id:1,'a.b':null}", "{_id:2,a:{b:" + v + "}}"),
          Map.of(
              "{exists:{path:'a.b'}}",
              2,
              "{equals:{path:'a.b',value:null}}",
              1,
              exactVectorQuery("a.b", "[1,0]"),
              1));
    }
  }

  @Test
  public void search_integerJoin_mustNotMatchFractionalAlias() throws Exception {
    try (var f = new Fixture(data())) {
      String mapping =
          """
          {mappings:{dynamic:{typeSet:'literal'},fields:{
            a:{type:'document',dynamic:{typeSet:'nested'}},
            fk:{type:'number',representation:'int64',indexDoubles:false}}},
           typeSets:[{name:'literal',types:[{type:'vector',similarity:'euclidean'},
                          {type:'number',representation:'int64'}]},
                     {name:'nested',types:[{type:'number',representation:'int64',
                                           indexDoubles:false}]}]}
          """;
      String id = f.create("integer-join", mapping);
      f.upsert(id, "{_id:1,'a.b':42.75}");
      f.upsert(id, "{_id:2,a:{b:42}}");
      f.upsert(id, "{_id:3,fk:42}");

      var hits =
          f.query(
                  id,
                  "{compound:{filter:[{join:{localField:'a.b',foreignField:'fk',"
                      + "operator:{equals:{path:'fk',value:42}}}}]}}")
              .getArray("results");

      assertThat(hits.stream().map(h -> h.asDocument().getNumber("_id").intValue()).toList())
          .containsExactly(2);
    }
  }

  @Test
  public void search_integerJoinSparseForeignAlias_preservesEmptyDomainOnReplay() throws Exception {
    try (var f = new Fixture(data())) {
      String original =
          f.create(
              "sparse-join",
              "{mappings:{dynamic:{typeSet:'lossy'},fields:{a:{type:'document',"
                  + "dynamic:{typeSet:'clean'}},"
                  + "fk:{type:'number',representation:'int64',indexDoubles:false}}},"
                  + "typeSets:[{name:'lossy',types:[{type:'number',representation:'int64'}]},"
                  + "{name:'clean',types:[{type:'number',representation:'int64',"
                  + "indexDoubles:false}]}]}");
      String fractional = "{_id:1,'a.b':42.75}";
      String localKey = "{_id:2,fk:42}";
      f.upsert(original, fractional);
      f.upsert(original, localKey);
      var exported = exportMappings(f, original);
      var mappings = BsonDocument.parse(exported.getMappingsJson());
      assertThat(mappings.getArray("emptyIntegerJoinPaths")).contains(new BsonString("a.b"));
      String replay = f.create("sparse-replay", exported.getDefinitionJson());
      f.upsert(replay, fractional);
      f.upsert(replay, localKey);

      String query =
          "{compound:{filter:[{join:{localField:'fk',foreignField:'a.b',operator:{"
              + "exists:{path:'a.b'}}}}]}}";
      assertThat(f.query(original, query).getArray("results")).isEmpty();
      assertThat(f.query(replay, query).getArray("results")).isEmpty();
      assertThat(BsonDocument.parse(exportMappings(f, replay).getMappingsJson()))
          .isEqualTo(mappings);
      f.upsert(original, "{_id:3,a:{b:[42,42]}}");
      assertThat(
              f.query(original, query).getArray("results").stream()
                  .map(hit -> hit.asDocument().getInt32("_id").getValue())
                  .toList())
          .containsExactly(2);
    }
  }

  @Test
  public void search_multiHighlightWithUnmappedSibling_marksMatchedText() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "highlight",
              ALIAS_TYPE_SETS.formatted(
                  "{type:'string',store:true}",
                  "{type:'string',store:true,multi:{exact:{type:'string',analyzer:"
                      + "'lucene.keyword'}}}"));
      f.upsert(id, "{_id:1,'a.b':'LEFT',a:{b:'blue'}}");

      var response =
          f.query(
              id,
              "{text:{path:{value:'a.b',multi:'exact'},query:'blue'},"
                  + "highlight:{path:{value:'a.b',multi:'exact'}}}");
      var text =
          response
              .getArray("results")
              .getFirst()
              .asDocument()
              .getArray("$searchHighlights")
              .getFirst()
              .asDocument()
              .getArray("texts")
              .getFirst()
              .asDocument();

      assertThat(text.getString("value").getValue()).isEqualTo("blue");
    }
  }

  @Test
  public void search_moreLikeThisWithMultiAlias_preservesHitsOnReplay() throws Exception {
    try (var f = new Fixture(data())) {
      String original =
          f.create(
              "like",
              ALIAS_TYPE_SETS.formatted(
                  "{type:'string',analyzer:'lucene.keyword',multi:{words:{type:"
                      + "'string',analyzer:'lucene.standard'}}}",
                  "{type:'string',analyzer:'lucene.keyword'}"));
      List<String> docs =
          List.of(
              "{_id:1,'a.b':'blue sky'}",
              "{_id:2,'a.b':'blue sea'}",
              "{_id:3,a:{b:'orange tree'}}");
      for (String doc : docs) {
        f.upsert(original, doc);
      }
      String replay = f.create("like-replay", exportMappings(f, original).getDefinitionJson());
      for (String doc : docs) {
        f.upsert(replay, doc);
      }
      String query = "{moreLikeThis:{like:{a:{b:'blue boat'}}}}";

      for (String index : List.of(original, replay)) {
        assertThat(
                f.query(index, query).getArray("results").stream()
                    .map(hit -> hit.asDocument().getInt32("_id").getValue())
                    .toList())
            .containsExactly(1, 2);
      }
    }
  }

  @Test
  public void searchMeta_unaliasedInt64FractionalRange_isIndependentOfPathDepth() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "depth",
              """
              {mappings:{dynamic:false,fields:{flat:{type:'number',representation:'int64'},
                n:{type:'document',fields:{v:{type:'number',representation:'int64'}}}}}}
              """);
      f.upsert(id, "{_id:1,flat:1,n:{v:1}}");
      f.upsert(id, "{_id:2,flat:2,n:{v:2}}");
      f.upsert(id, "{_id:3,flat:1,n:{v:1}}");
      String facet = "{type:'number',path:'%s',boundaries:[1.5,2.5],default:'other'}";

      for (String field : List.of("flat", "n.v")) {
        assertThat(
                facetBuckets(f, "depth", facet.formatted(field)).stream()
                    .map(bucket -> bucket.asDocument().getNumber("count").intValue())
                    .toList())
            .containsExactly(2, 1)
            .inOrder();
      }
    }
  }

  @Test
  public void search_scopedSortWithSingleObservedNumericAlias_preservesHitsOnReplay()
      throws Exception {
    var flags = DynamicFeatureFlagRegistry.communityDefault();
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            FeatureFlags.communityDefaults(),
            flags)) {
      flags.updateDynamicFeatureFlags(
          List.of(enabledFlag(DynamicFeatureFlags.ENABLE_EMBEDDED_SCOPED_SORT)));
      String id =
          f.create(
              "scoped",
              """
              {mappings:{fields:{title:{type:'string'},items:{type:'embeddedDocuments',
                    dynamic:{typeSet:'literal'},
                    fields:{a:{type:'document',dynamic:{typeSet:'nested'}}}}}},
               typeSets:[{name:'literal',types:[{type:'vector',similarity:'euclidean'},
                               {type:'number',representation:'int64'}]},
                         {name:'nested',types:[{type:'number'}]}]}
              """);
      String high = "{_id:1,title:'coffee',items:[{'a.b':8}]}";
      String low = "{_id:2,title:'coffee',items:[{'a.b':1}]}";
      f.upsert(id, high);
      f.upsert(id, low);
      String replay = f.create("scoped-replay", exportMappings(f, id).getDefinitionJson());
      f.upsert(replay, high);
      f.upsert(replay, low);
      String query =
          "{text:{path:'title',query:'coffee'},sort:{'items.a.b':{order:1,"
              + "embeddedDocument:{path:'items',operator:{exists:{path:'items.a.b'}}}}}}";

      var expected = f.query(replay, query).getArray("results");
      assertThat(expected.stream().map(h -> h.asDocument().getNumber("_id").intValue()).toList())
          .containsExactly(2, 1)
          .inOrder();
      assertThat(f.query(id, query).getArray("results")).isEqualTo(expected);
    }
  }

  @Test
  public void upsert_acceptedAliasedStringOptions_canIndexBothSpellings() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "options",
              ALIAS_TYPE_SETS.formatted(
                  "{type:'string',indexOptions:'docs'}", "{type:'string',indexOptions:'offsets'}"));
      f.upsert(id, "{_id:1,'a.b':'blue'}");
      f.upsert(id, "{_id:2,a:{b:'orange'}}");

      assertThat(f.query(id, "{text:{path:'a.b',query:'orange'}}").getArray("results")).hasSize(1);
    }
  }

  @Test
  public void getIndexMappings_scalarOnlyAliases_preserveLiteralAndNestedValues() throws Exception {
    try (var f = new Fixture(data())) {
      String definition =
          ALIAS_TYPE_SETS
              .formatted("{type:'number',representation:'int64'}", "{type:'number'}")
              .replace("{type:'vector',similarity:'euclidean'},", "");
      assertFacetReplay(
          f,
          "scalar",
          definition,
          List.of("{_id:1,'a.b':1}", "{_id:2,a:{b:8}}"),
          "{type:'number',path:'a.b',boundaries:[0,5,10]}",
          List.of(1, 1));
      String id = f.create("ordinary-dynamic", "{mappings:{dynamic:true}}");
      f.upsert(id, "{_id:1,'a.b':1,a:{b:8}}");
      var fields =
          BsonDocument.parse(exportMappings(f, id).getMappingsJson()).getDocument("fields");
      assertThat(fields.keySet()).containsAtLeast("a.b", "a");
    }
  }

  @Test
  public void search_incompatibleStringLayouts_preservePhraseTermsAndHighlightsOnReplay()
      throws Exception {
    try (var f = new Fixture(data())) {
      String original =
          f.create(
              "variants",
              ALIAS_TYPE_SETS.formatted(
                  "{type:'string',indexOptions:'docs',norms:'omit'}",
                  "{type:'string',indexOptions:'offsets'}"));
      var documents =
          List.of(
              "{_id:1,'a.b':'red hat',a:{b:'blue bell'}}",
              "{_id:2,'a.b':'blue bell'}",
              "{_id:3,a:{b:'red hat'}}");
      for (String document : documents) {
        f.upsert(original, document);
      }
      String replay = f.create("variants-replay", exportMappings(f, original).getDefinitionJson());
      for (String document : documents) {
        f.upsert(replay, document);
      }
      for (String index : List.of(original, replay)) {
        String both = "{text:{path:'a.b',query:'red blue',matchCriteria:'all'}}";
        assertThat(
                f.query(index, both).getArray("results").stream()
                    .map(hit -> hit.asDocument().getInt32("_id").getValue())
                    .toList())
            .containsExactly(1);
        String phrase = "{phrase:{path:'a.b',query:'blue bell'}}";
        assertThat(
                f.query(index, phrase).getArray("results").stream()
                    .map(hit -> hit.asDocument().getInt32("_id").getValue())
                    .toList())
            .containsExactly(1);
        assertThat(
                f.query(index, "{queryString:{defaultPath:'a.b',query:'blue'}}")
                    .getArray("results"))
            .hasSize(2);
        var highlighted =
            f.query(index, "{text:{path:'a.b',query:'blue'},highlight:{path:'a.b'}}")
                .getArray("results");
        assertThat(highlighted).hasSize(2);
        for (var hit : highlighted) {
          assertThat(
                  hit.asDocument().getArray("$searchHighlights").stream()
                      .flatMap(passage -> passage.asDocument().getArray("texts").stream())
                      .map(BsonValue::asDocument)
                      .filter(text -> text.getString("type").getValue().equals("hit"))
                      .map(text -> text.getString("value").getValue())
                      .toList())
              .containsExactly("blue");
        }
      }
    }
  }

  private static final String ALIAS_TYPE_SETS =
      """
      {mappings:{dynamic:{typeSet:'d'},fields:{a:{type:'document',dynamic:{typeSet:'s'}}}},
       typeSets:[{name:'d',types:[{type:'vector',similarity:'euclidean'},%s]},
                {name:'s',types:[%s]}]}
      """;

  @Test
  public void createAndUpdateIndex_conflictingLegacyAndModernVectorAliases_rejectBeforePublication()
      throws Exception {
    Similarity.load();
    String mapping =
        """
        {numPartitions:2,mappings:{fields:{title:{type:'string'},
          'a.b':{type:'vector',numDimensions:2,similarity:'euclidean'},
          a:{type:'document',fields:{b:{type:'knnVector',dimensions:%d,similarity:'%s'}}}}}}
        """;
    try (var f = new Fixture(data())) {
      var id = f.create("compatible-vector-aliases", mapping.formatted(2, "euclidean"));
      var generation = f.ready(id, 1).getGenerationId();
      f.upsert(id, "{_id:1,'a.b':[1,0],title:'control'}");
      f.upsert(id, "{_id:3,a:{b:[0,1]},title:'control'}");
      String exact = exactVectorQuery("a.b", "[1,0]");
      assertThat(hitIds(f.query(id, exact))).containsExactly(1, 3);

      var failedUpdate =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.catalog.updateIndex(
                      UpdateIndexRequest.newBuilder()
                          .setIndexId(id)
                          .setExpectedRevision(1)
                          .setDefinitionBson(bson(mapping.formatted(3, "euclidean")))
                          .build()));
      assertThat(failedUpdate.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(f.ready(id, 1).getGenerationId()).isEqualTo(generation);
      assertThat(hitIds(f.query(id, exact))).containsExactly(1, 3);
      assertThat(hitIds(f.query(id, "{text:{path:'title',query:'control'}}")))
          .containsExactly(1, 3);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () -> f.create("conflicting-vector-aliases", mapping.formatted(2, "cosine")))
                  .getMessage())
          .contains("Conflicting vector specifications");
    }
  }

  @Test
  public void search_vectorFilterWithMoreLikeThis_usesAllPartitions() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "vector-mlt-filter",
              """
              {numPartitions:2,mappings:{fields:{title:{type:'string'},
                v:{type:'vector',numDimensions:2,similarity:'euclidean'}}}}
              """);
      f.upsert(id, "{_id:1,title:'shared polar',v:[1,0]}");
      f.upsert(id, "{_id:3,title:'shared',v:[1,0]}");
      f.upsert(id, "{_id:4,title:'other',v:[1,0]}");
      var vector = "{vectorSearch:{path:'v',queryVector:[1,0],limit:8,exact:true%s}}";
      assertThat(hitIds(f.query(id, vector.formatted("")))).containsExactly(1, 3, 4);
      assertThat(
              hitIds(f.query(id, vector.formatted(",filter:{text:{path:'title',query:'shared'}}"))))
          .containsExactly(1, 3);
      assertThat(
              hitIds(
                  f.query(id, vector.formatted(",filter:{moreLikeThis:{like:{title:'shared'}}}"))))
          .containsExactly(1, 3);
      assertThat(
              hitIds(
                  f.query(
                      id,
                      vector.formatted(
                          ",filter:{compound:{must:[{moreLikeThis:{like:{title:'shared'}}}]}}"))))
          .containsExactly(1, 3);
      assertThat(
              hitIds(
                  f.query(id, vector.formatted(",filter:{moreLikeThis:{like:{title:'polar'}}}"))))
          .isEmpty();
    }
  }

  @Test
  public void search_moreLikeThisTermLimit_ranksAgainstEachFieldsDocumentCount() throws Exception {
    try (var f = new Fixture(data())) {
      var single = f.create("sparse-mlt-one", "{mappings:{dynamic:true}}");
      var multi = f.create("sparse-mlt-two", "{numPartitions:2,mappings:{dynamic:true}}");
      String words =
          java.util.stream.IntStream.range(0, 25)
              .mapToObj(i -> "word" + i)
              .collect(java.util.stream.Collectors.joining(" "));
      var docs =
          java.util.stream.IntStream.rangeClosed(1, 32)
              .mapToObj(
                  i -> {
                    String common = i >= 3 && i <= 5 ? words : "other";
                    return "{_id:%d,common:'%s'%s}"
                        .formatted(i, common, i <= 2 ? ",rare:'polar'" : "");
                  })
              .toList();
      upsertVisibleBatch(f, single, docs);
      upsertVisibleBatch(f, multi, docs.reversed());
      assertThat(hitIds(f.query(multi, "{exists:{path:'common'}}"))).hasSize(32);
      String query = "{moreLikeThis:{like:{common:'%s',rare:'polar'}}}".formatted(words);
      assertThat(hitIds(f.query(single, query))).containsExactly(3, 4, 5);
      assertThat(hitIds(f.query(multi, query))).containsExactly(3, 4, 5);
      assertThat(hitIds(f.query(multi, "{moreLikeThis:{like:{rare:'polar',common:'word0'}}}")))
          .containsExactly(1, 2, 3, 4, 5);
    }
  }

  @Test
  public void search_moreLikeThisTiedCandidates_preservesLuceneSelectionAcrossPartitions()
      throws Exception {
    try (var f = new Fixture(data())) {
      var single = f.create("mlt-ties-one", "{mappings:{dynamic:true}}");
      var multi = f.create("mlt-ties-two", "{numPartitions:2,mappings:{dynamic:true}}");
      var docs =
          IntStream.range(0, 80)
              .mapToObj(i -> "{_id:%d,common:'word%d'}".formatted(i + 1, i / 2))
              .toList();
      var words =
          IntStream.range(0, 40)
              .mapToObj(i -> ("word" + i + " ").repeat(i % 2 == 0 ? 3 : 1))
              .collect(java.util.stream.Collectors.joining(" "));
      var query = "{moreLikeThis:{like:{common:'%s'}}}".formatted(words);
      upsertVisibleBatch(f, single, docs);
      upsertVisibleBatch(f, multi, docs.reversed());

      var expected = hitIds(f.query(single, query));
      var actual = hitIds(f.query(multi, query));

      assertThat(expected).hasSize(50);
      assertThat(expected).containsAtLeast(67, 68);
      assertThat(expected).containsNoneOf(47, 48);
      assertThat(actual).containsExactlyElementsIn(expected);
    }
  }

  @Test
  public void searchMeta_numericFacetExclusion_keepsOtherSpellingsAndOrdinarySearch()
      throws Exception {
    try (var f = new Fixture(data())) {
      String mapping =
          """
          {numPartitions:2,mappings:{fields:{
            'a.b':[{type:'numberFacet',indexDoubles:false},{type:'number'}],
            a:{type:'document',fields:{b:{type:'number'}}}}}}
          """;
      var docs = List.of("{_id:1,'a.b':4.5}", "{_id:2,a:{b:4.5}}", "{_id:3,'a.b':3}");
      var id = f.create("facet-exclusion-search", mapping);
      upsertAll(f, id, docs);
      assertThat(hitIds(f.query(id, "{equals:{path:'a.b',value:4.5}}"))).containsExactly(1, 2);
      assertFacetReplay(
          f,
          "facet-exclusion-replay",
          mapping,
          docs,
          "{type:'number',path:'a.b',boundaries:[0,10],default:'other'}",
          List.of(2, 1));
    }
  }

  @Test
  public void searchMeta_singleLegacyDoubleFacet_acceptsTrailingNaN() throws Exception {
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "legacy-double",
              "{mappings:{fields:{x:{type:'numberFacet',representation:'double'}}}}");
      upsertAll(
          f, id, List.of("{_id:1,x:-2.0}", "{_id:2,x:5.0}", "{_id:3,x:12.0}", "{_id:4,x:NaN}"));

      var buckets =
          facetBuckets(
              f,
              "legacy-double",
              "{type:'number',path:'x',boundaries:[0.0,10.0,NaN],default:'other'}");

      assertThat(buckets.stream().map(b -> b.asDocument().getNumber("count").intValue()).toList())
          .containsExactly(1, 1, 2)
          .inOrder();
      assertInvalidFacetOrder(f, "legacy-double", "{type:'number',path:'x',boundaries:[NaN,0,10]}");
    }
  }

  @Test
  public void searchMeta_singleRepresentation_validatesFacetsAndAggregationGroups()
      throws Exception {
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "single",
              """
              {mappings:{fields:{x:{type:'number',representation:'double'},
                a:{type:'document',fields:{b:{type:'number',representation:'int64'}}}}}}
              """);
      f.upsert(id, "{_id:1,x:1.0,a:{b:1}}");

      assertInvalidFacetOrder(f, "single", "{type:'number',path:'x',boundaries:[NaN,0,10]}");
      assertInvalidFacetOrder(f, "single", HIGH_PRECISION_FACET);
      assertInvalidFacetOrder(
          f,
          "single",
          "{type:'number',path:'x',boundaries:[NaN,0,10],aggregations:{n:{type:'count'}}}");
    }
  }

  @Test
  public void searchMeta_legacyFacetShadowsInt64_usesOnlyEffectiveFacetRepresentations()
      throws Exception {
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "shadowed",
              """
              {mappings:{fields:{'a.b':[{type:'number',representation:'int64'},
                {type:'numberFacet',representation:'double'}],
                a:{type:'document',fields:{b:{type:'number',representation:'double'}}}}}}
              """);
      var docs = List.of("{_id:1,'a.b':-2}", "{_id:2,a:{b:-2.0}}");
      upsertAll(f, id, docs);
      var replay = f.create("shadowed-replay", exportMappings(f, id).getDefinitionJson());
      upsertAll(f, replay, docs);
      String facet = "{type:'number',path:'a.b',boundaries:[NaN,0,10]}";

      assertInvalidFacetOrder(f, "shadowed", facet);
      assertInvalidFacetOrder(f, "shadowed-replay", facet);
      var groups =
          facetBuckets(
              f,
              "shadowed",
              "{type:'number',path:'a.b',boundaries:[NaN,0,10],aggregations:{n:{type:'count'}}}");
      assertThat(groups.stream().map(b -> b.asDocument().getNumber("n").intValue()).toList())
          .containsExactly(2, 0)
          .inOrder();
    }
  }

  @Test
  public void searchMeta_singleRepresentationAliases_rejectsBoundariesThatConvertToTheSameInteger()
      throws Exception {
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "legacy-alias",
              """
              {mappings:{fields:{'a.b':{type:'numberFacet',representation:'int64'},
                a:{type:'document',fields:{b:{type:'numberFacet',representation:'int64'}}}}}}
              """);
      f.upsert(id, "{_id:1,'a.b':1,a:{b:2}}");

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  facetBuckets(
                      f, "legacy-alias", "{type:'number',path:'a.b',boundaries:[1.1,1.9,3]}"));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(error).hasMessageThat().contains("resolve to the same number");
    }
  }

  private static void assertInvalidFacetOrder(Fixture fixture, String index, String facet) {
    var error =
        assertThrows(StatusRuntimeException.class, () -> facetBuckets(fixture, index, facet));
    assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(error).hasMessageThat().contains("must be distinct numbers in ascending order");
  }

  @Test
  public void searchMeta_mixedLegacyDoubleAndInt64Facet_ordersNaNFirst() throws Exception {
    try (var f = new Fixture(data())) {
      String mapping =
          """
          {mappings:{fields:{'a.b.c':{type:'numberFacet',representation:'double'},
            a:{type:'document',fields:{'b.c':{type:'numberFacet',representation:'double'},
              b:{type:'document',fields:{c:{type:'number',representation:'int64'}}}}}}}}
          """;
      var docs =
          List.of(
              "{_id:1,'a.b.c':-2.0}",
              "{_id:2,a:{b:{c:-2}}}",
              "{_id:3,'a.b.c':NaN,a:{'b.c':5.0,b:{c:5}}}",
              "{_id:4,'a.b.c':NaN}",
              "{_id:5,'a.b.c':1.0,a:{'b.c':2.0}}");

      assertFacetReplay(
          f,
          "mixed-nan",
          mapping,
          docs,
          "{type:'number',path:'a.b.c',boundaries:[NaN,0,10],default:'other'}",
          List.of(4, 2, 0));
      assertInvalidFacetOrder(
          f, "mixed-nan", "{type:'number',path:'a.b.c',boundaries:[0.0,10.0,NaN]}");
      assertFacetReplay(
          f,
          "mixed-finite",
          mapping,
          docs,
          "{type:'number',path:'a.b.c',boundaries:[-10,0,10],default:'other'}",
          List.of(2, 2, 1));
    }
  }

  @Test
  public void searchMeta_mixedLegacyAndModernFacet_preservesAdjacentInt64Edges() throws Exception {
    try (var f = new Fixture(data())) {
      String mapping =
          """
          {numPartitions:2,mappings:{fields:{'a.b':{type:'%s',representation:'int64'},
            a:{type:'document',fields:{b:{type:'number',representation:'double'}}}}}}
          """;
      var docs =
          List.of(
              "{_id:1,a:{b:{$numberDouble:'9007199254740992'}}}",
              "{_id:3,'a.b':{$numberLong:'9007199254740993'}}");
      String facet =
          """
          {type:'number',path:'a.b',boundaries:[{$numberLong:'9007199254740992'},
          {$numberLong:'9007199254740993'},{$numberLong:'9007199254740994'}],default:'other'}
          """;
      assertFacetReplay(
          f, "precise-modern-facet", mapping.formatted("number"), docs, facet, List.of(1, 1, 0));
      assertFacetReplay(
          f,
          "precise-legacy-facet",
          mapping.formatted("numberFacet"),
          docs.reversed(),
          facet,
          List.of(1, 1, 0));
    }
  }

  @Test
  public void searchMeta_legacyFacetAliases_countOneDocumentInSeparateBuckets() throws Exception {
    try (var f = new Fixture(data())) {
      String mapping =
          """
          {mappings:{fields:{'a.b':{type:'%1$sFacet'},
            a:{type:'document',fields:{b:{type:'%1$sFacet'}}}}}}
          """;
      assertFacetReplay(
          f,
          "two-legacy-numbers",
          mapping.formatted("number"),
          List.of("{_id:1,'a.b':3,a:{b:12}}"),
          "{type:'number',path:'a.b',boundaries:[0,10,20],default:'other'}",
          List.of(1, 1, 0));
      assertFacetReplay(
          f,
          "two-legacy-dates",
          mapping.formatted("date"),
          List.of(
              "{_id:1,'a.b':{$date:'2025-06-01T00:00:00Z'},a:{b:{$date:'2026-06-01T00:00:00Z'}}}"),
          """
          {type:'date',path:'a.b',boundaries:[{$date:'2025-01-01T00:00:00Z'},
            {$date:'2026-01-01T00:00:00Z'},{$date:'2027-01-01T00:00:00Z'}],default:'other'}
          """,
          List.of(1, 1, 0));
    }
  }

  @Test
  public void searchMeta_stringFacetAndTokenAliases_countEachLabelOncePerDocument()
      throws Exception {
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "legacy-string-facet-aliases",
              """
              {numPartitions:2,mappings:{fields:{'a.b':{type:'stringFacet'},
                a:{type:'document',fields:{b:{type:'token'}}}}}}
              """);
      var docs =
          List.of(
              "{_id:1,'a.b':'red'}",
              "{_id:2,a:{b:'blue'}}",
              "{_id:3,'a.b':'red',a:{b:['red','red']}}",
              "{_id:4,'a.b':'red',a:{b:'blue'}}");
      upsertAll(f, id, docs);
      String replay =
          f.create("legacy-string-facet-replay", exportMappings(f, id).getDefinitionJson());
      upsertAll(f, replay, docs.reversed());
      assertStringAliasFacets(f, id);
      assertStringAliasFacets(f, replay);
    }
  }

  private static void assertStringAliasFacets(Fixture f, String id) throws Exception {
    var response =
        f.queries.searchMeta(
            SearchMetaRequest.newBuilder()
                .setTargetIndexId(id)
                .setQueryBson(bson("{facet:{facets:{g:{type:'string',path:'a.b'}}}}"))
                .build());
    var buckets =
        new RawBsonDocument(response.getMetadataBson().toByteArray())
            .getDocument("facet")
            .getDocument("g")
            .getArray("buckets");
    assertThat(
            buckets.stream()
                .map(BsonValue::asDocument)
                .collect(
                    java.util.stream.Collectors.toMap(
                        b -> b.getString("_id").getValue(), b -> b.getNumber("count").intValue())))
        .containsExactly("red", 3, "blue", 2);
  }

  private static void upsertVisibleBatch(Fixture fixture, String index, List<String> documents) {
    assertThat(
            fixture
                .docs
                .upsert(
                    UpsertRequest.newBuilder()
                        .setIndexId(index)
                        .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
                        .addAllDocumentsBson(
                            documents.stream().map(StandaloneGrpcServerTest::bson).toList())
                        .build())
                .getIndexedCount())
        .isEqualTo(documents.size());
  }

  private static void upsertAll(Fixture fixture, String index, List<String> documents)
      throws Exception {
    for (var document : documents) {
      fixture.upsert(index, document);
    }
  }

  @Test
  public void createAndUpdateIndex_conflictingExplicitVectorAliases_rejectBeforePublication()
      throws Exception {
    Similarity.load();
    Path directory = data();
    String id;
    String generation;
    String mapping =
        """
        {numPartitions:2,mappings:{dynamic:false,fields:{title:{type:'string'},
          'a.b':{type:'vector',numDimensions:2,similarity:'euclidean'},
          a:{type:'document',fields:{b:{type:'vector',numDimensions:%d,similarity:'%s'}}}}}}
        """;
    String exact = exactVectorQuery("a.b", "[1,0]");
    String text = "{text:{path:'title',query:'control'}}";
    try (var f = new Fixture(directory)) {
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () -> f.create("conflict", mapping.formatted(3, "euclidean")))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () -> f.create("similarity", mapping.formatted(2, "cosine")))
                  .getMessage())
          .contains("Conflicting vector specifications");

      id = f.create("compatible", mapping.formatted(2, "euclidean"));
      generation = f.ready(id, 1).getGenerationId();
      String literal = "{_id:1,'a.b':" + bsonFloatVector(1, 0) + ",title:'control'}";
      String nested = "{_id:3,a:{b:[0,1]},title:'control'}";
      f.upsert(id, nested);
      f.upsert(id, literal);
      assertThat(hitIds(f.query(id, exact))).containsExactly(1, 3);
      var failedUpdate =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.catalog.updateIndex(
                      UpdateIndexRequest.newBuilder()
                          .setIndexId(id)
                          .setExpectedRevision(1)
                          .setDefinitionBson(bson(mapping.formatted(3, "euclidean")))
                          .build()));
      assertThat(failedUpdate.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(f.ready(id, 1).getGenerationId()).isEqualTo(generation);
      var replay = f.create("vector-replay", exportMappings(f, id).getDefinitionJson());
      f.upsert(replay, literal);
      f.upsert(replay, nested);
      assertThat(hitIds(f.query(replay, exact))).containsExactly(1, 3);
    }
    try (var f = new Fixture(directory)) {
      assertThat(f.ready(id, 1).getGenerationId()).isEqualTo(generation);
      assertThat(hitIds(f.query(id, exact))).containsExactly(1, 3);
      assertThat(hitIds(f.query(id, text))).containsExactly(1, 3);
    }
  }

  @Test
  public void getIndexMappings_sparseHighlightStorage_preservesEmptyHighlights() throws Exception {
    Path directory = data();
    String replay;
    String doc = "{_id:1,'a.b':'red hat'}";
    String highlight = "{text:{path:'a.b',query:'red'},highlight:{path:'a.b'}}";
    try (var f = new Fixture(directory)) {
      var source =
          f.create(
              "sparse-highlight",
              ALIAS_TYPE_SETS.formatted("{type:'string',store:false}", "{type:'string'}"));
      f.upsert(source, doc);
      assertThat(highlightedTerms(f.query(source, highlight))).isEqualTo(Map.of(1, List.of()));
      replay = f.create("sparse-highlight-replay", exportMappings(f, source).getDefinitionJson());
      f.upsert(replay, doc);
      assertThat(highlightedTerms(f.query(replay, highlight))).isEqualTo(Map.of(1, List.of()));
      f.upsert(replay, "{_id:2,a:{b:'red hat'}}");
      assertThat(highlightedTerms(f.query(replay, highlight))).isEqualTo(Map.of(1, List.of()));
      f.upsert(source, "{_id:2,a:{b:'red hat'}}");
      var dense = f.create("dense-highlight-replay", exportMappings(f, source).getDefinitionJson());
      f.upsert(dense, doc);
      f.upsert(dense, "{_id:2,a:{b:'red hat'}}");
      var expected = Map.of(1, List.<String>of(), 2, List.of("red"));
      assertThat(highlightedTerms(f.query(source, highlight))).isEqualTo(expected);
      assertThat(highlightedTerms(f.query(dense, highlight))).isEqualTo(expected);
      var unstored =
          f.create("unstored", "{mappings:{fields:{'a.b':{type:'string',store:false}}}}");
      f.upsert(unstored, doc);
      assertThat(
              assertThrows(StatusRuntimeException.class, () -> f.query(unstored, highlight))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }
    try (var f = new Fixture(directory)) {
      f.ready(replay, 1);
      assertThat(highlightedTerms(f.query(replay, highlight))).isEqualTo(Map.of(1, List.of()));
      var repeated =
          f.create("repeated-highlight-replay", exportMappings(f, replay).getDefinitionJson());
      f.upsert(repeated, doc);
      assertThat(highlightedTerms(f.query(repeated, highlight))).isEqualTo(Map.of(1, List.of()));
    }
  }

  @Test
  public void search_partialHighlightProjection_countsOnlyEligibleValues() throws Exception {
    try (var f = new Fixture(data())) {
      String literalFirst = "{_id:1,'a.b':'hidden',a:{b:'blue'}}";
      String nestedFirst = "{_id:2,a:{b:'blue'},'a.b':'hidden'}";
      String query = "{text:{path:'a.b',query:'blue'},highlight:{path:'a.b',maxCharsToExamine:4}}";
      var source =
          f.create(
              "projection-budget",
              ALIAS_TYPE_SETS.formatted("{type:'string',store:false}", "{type:'string'}"));
      f.upsert(source, literalFirst);
      f.upsert(source, nestedFirst);
      var replay =
          f.create("projection-budget-replay", exportMappings(f, source).getDefinitionJson());
      f.upsert(replay, literalFirst);
      f.upsert(replay, nestedFirst);
      var expected = Map.of(1, List.of("blue"), 2, List.of("blue"));
      assertThat(highlightedTerms(f.query(source, query))).isEqualTo(expected);
      assertThat(highlightedTerms(f.query(replay, query))).isEqualTo(expected);
      assertThat(highlightedTerms(f.query(source, query.replace("blue", "hidden"))))
          .isEqualTo(Map.of(1, List.of(), 2, List.of()));
    }
  }

  @Test
  public void search_splitHighlightProjection_chargesForStoredEmptyValue() throws Exception {
    try (var f = new Fixture(data())) {
      var source =
          f.create(
              "empty-projection-budget",
              """
              {mappings:{fields:{'a.b.c':{type:'string',norms:'omit'},
                a:{type:'document',fields:{'b.c':{type:'string',store:false},
                  b:{type:'document',fields:{c:{type:'string'}}}}}}}}
              """);
      f.upsert(source, "{_id:1,'a.b.c':'',a:{b:{c:'blue'}}}");
      f.upsert(source, "{_id:2,a:{b:{c:'blue'}},'a.b.c':''}");
      String query =
          "{text:{path:'a.b.c',query:'blue'},highlight:{path:'a.b.c',maxCharsToExamine:%d}}";
      assertThat(highlightedTerms(f.query(source, query.formatted(4))))
          .isEqualTo(Map.of(1, List.of(), 2, List.of("blue")));
      assertThat(highlightedTerms(f.query(source, query.formatted(5))))
          .isEqualTo(Map.of(1, List.of("blue"), 2, List.of("blue")));
    }
  }

  @Test
  public void searchMeta_facetColumnsAcrossBsonSpellings_countEachDocumentOnce() throws Exception {
    try (var f = new Fixture(data())) {
      String mapping =
          """
          {numPartitions:2,mappings:{fields:{'a.b':{type:'%sFacet'},
            a:{type:'document',fields:{b:{type:'%s'}}}}}}
          """;
      assertFacetReplay(
          f,
          "legacy-number-alias",
          mapping.formatted("number", "number"),
          List.of(
              "{_id:1,'a.b':5}", "{_id:2,a:{b:6}}", "{_id:3,'a.b':7,a:{b:8}}", "{_id:4,'a.b':20}"),
          "{type:'number',path:'a.b',boundaries:[0,10],default:'other'}",
          List.of(3, 1));
      String in = "{$date:'2025-07-01T00:00:00Z'}";
      String out = "{$date:'2026-07-01T00:00:00Z'}";
      assertFacetReplay(
          f,
          "legacy-date-alias",
          mapping.formatted("date", "date"),
          List.of(
              "{_id:1,'a.b':%s}".formatted(in),
              "{_id:2,a:{b:%s}}".formatted(in),
              "{_id:3,'a.b':%1$s,a:{b:%1$s}}".formatted(in),
              "{_id:4,'a.b':%s}".formatted(out)),
          """
          {type:'date',path:'a.b',default:'other',
           boundaries:[{$date:'2025-01-01T00:00:00Z'},{$date:'2026-01-01T00:00:00Z'}]}
          """,
          List.of(3, 1));
    }
  }

  @Test
  public void search_moreLikeThisAcrossPartitions_selectsTermsBeforeFanOut() throws Exception {
    try (var f = new Fixture(data())) {
      String mapping =
          "{numPartitions:2,"
              + ALIAS_TYPE_SETS
                  .formatted("{type:'string',norms:'omit'}", "{type:'string'}")
                  .strip()
                  .substring(1);
      var source = f.create("partition-mlt", mapping);
      String literal = "{_id:1,'a.b':'shared polar'}";
      String nested = "{_id:3,a:{b:'shared polar'}}";
      f.upsert(source, literal);
      assertThat(hitIds(f.query(source, "{moreLikeThis:{like:{'a.b':'shared polar'}}}"))).isEmpty();
      f.upsert(source, nested);
      f.upsert(source, "{_id:4,'a.b':'rare',a:{b:'rare'}}");
      var replay = f.create("partition-mlt-replay", exportMappings(f, source).getDefinitionJson());
      f.upsert(replay, nested);
      f.upsert(replay, literal);
      String query = "{compound:{must:[{moreLikeThis:{like:{a:{b:'shared polar'}}}}]}}";
      assertThat(hitIds(f.query(source, query))).containsExactly(1, 3);
      assertThat(hitIds(f.query(replay, query))).containsExactly(1, 3);
      assertThat(hitIds(f.query(source, "{moreLikeThis:{like:{'a.b':'rare'}}}"))).isEmpty();
    }
  }

  @Test
  public void updateIndex_additiveNestedMulti_preservesGenerationAndExistingHits()
      throws Exception {
    assertNestedMultiUpdate(IndexUpdateMode.INDEX_UPDATE_MODE_AUTO);
  }

  @Test
  public void updateIndex_additiveNestedMultiWithRequirePreserve_keepsGeneration()
      throws Exception {
    assertNestedMultiUpdate(IndexUpdateMode.INDEX_UPDATE_MODE_REQUIRE_PRESERVE);
  }

  private void assertNestedMultiUpdate(IndexUpdateMode mode) throws Exception {
    Path directory = data();
    String id;
    String generation;
    String baseQuery = "{text:{path:'doc.x',query:'oldword'}}";
    String unrelated = "{text:{path:'tag',query:'barrier'}}";
    String exact = "{text:{path:{value:'doc.x',multi:'exact'},query:'oldword'}}";
    try (var f = new Fixture(directory)) {
      String base =
          """
          {mappings:{dynamic:true,fields:{doc:{type:'document',dynamic:false,fields:{x:%s}}}}}
          """;
      id = f.create("additive-nested-multi", base.formatted("{type:'string'}"));
      generation = f.ready(id, 1).getGenerationId();
      String nested = "{_id:1,doc:{x:'oldword'},tag:'barrier'}";
      String literal = "{_id:2,'doc.x':'oldword',tag:'barrier'}";
      f.upsert(id, nested);
      f.upsert(id, literal);
      assertThat(hitIds(f.query(id, baseQuery))).containsExactly(1, 2);

      f.catalog.updateIndex(
          UpdateIndexRequest.newBuilder()
              .setIndexId(id)
              .setExpectedRevision(1)
              .setUpdateMode(mode)
              .setDefinitionBson(
                  bson(
                      base.formatted(
                          "{type:'string',multi:{exact:"
                              + "{type:'string',analyzer:'lucene.keyword'}}}")))
              .build());
      var after = f.ready(id, 2);

      assertThat(after.getGenerationId()).isEqualTo(generation);
      assertThat(hitIds(f.query(id, baseQuery))).containsExactly(1, 2);
      assertThat(hitIds(f.query(id, unrelated))).containsExactly(1, 2);
      assertThat(hitIds(f.query(id, exact))).isEmpty();
      f.upsert(id, nested);
      f.upsert(id, literal);
      assertThat(hitIds(f.query(id, exact))).containsExactly(1);
    }
    try (var f = new Fixture(directory)) {
      assertThat(f.ready(id, 2).getGenerationId()).isEqualTo(generation);
      assertThat(hitIds(f.query(id, baseQuery))).containsExactly(1, 2);
      assertThat(hitIds(f.query(id, unrelated))).containsExactly(1, 2);
      assertThat(hitIds(f.query(id, exact))).containsExactly(1);
    }
  }

  @Test
  public void search_moreLikeThisAcrossLayouts_countsDistinctDocuments() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "split-mlt",
              ALIAS_TYPE_SETS.formatted("{type:'string',norms:'omit'}", "{type:'string'}"));
      String query = "{moreLikeThis:{like:{a:{b:'shared polar'}}}}";
      f.upsert(id, "{_id:4,'a.b':'unique','a':{b:'unique'}}");
      assertThat(hitIds(f.query(id, "{moreLikeThis:{like:{'a.b':'unique'}}}"))).isEmpty();
      f.upsert(id, "{_id:1,'a.b':'shared polar'}");
      f.upsert(id, "{_id:2,a:{b:'shared polar'}}");
      assertThat(hitIds(f.query(id, query))).containsExactly(1, 2);
      f.upsert(id, "{_id:3,'a.b':'shared polar'}");
      assertThat(hitIds(f.query(id, query))).containsExactly(1, 2, 3);
      String replay = f.create("split-mlt-replay", exportMappings(f, id).getDefinitionJson());
      f.upsert(replay, "{_id:1,'a.b':'shared polar'}");
      f.upsert(replay, "{_id:2,a:{b:'shared polar'}}");
      assertThat(hitIds(f.query(replay, query))).containsExactly(1, 2);
    }
  }

  @Test
  public void getIndexMappings_sparsePhraseLayout_preservesSuccessfulEmptyResult()
      throws Exception {
    Path directory = data();
    String replay;
    String phrase = "{phrase:{path:'a.b',query:'red hat'}}";
    String quoted =
        """
        {queryString:{defaultPath:'a.b',query:'"red hat"'}}
        """;
    try (var f = new Fixture(directory)) {
      String id =
          f.create(
              "sparse-phrase",
              ALIAS_TYPE_SETS.formatted(
                  "{type:'string',indexOptions:'docs'}", "{type:'string',indexOptions:'offsets'}"));
      String doc = "{_id:1,'a.b':'red hat'}";
      f.upsert(id, doc);
      assertThat(hitIds(f.query(id, phrase))).isEmpty();
      assertThat(hitIds(f.query(id, quoted))).isEmpty();

      replay = f.create("sparse-phrase-replay", exportMappings(f, id).getDefinitionJson());
      f.upsert(replay, doc);

      assertThat(hitIds(f.query(replay, phrase))).isEmpty();
      assertThat(hitIds(f.query(replay, quoted))).isEmpty();
      assertThat(hitIds(f.query(replay, "{phrase:{path:'a.b',query:'red'}}"))).containsExactly(1);
      assertThat(exportMappings(f, replay).getDefinitionJson()).contains("emptyPhrasePositions");
      f.upsert(id, "{_id:2,a:{b:'red hat'}}");
      assertThat(hitIds(f.query(id, phrase))).containsExactly(2);
      assertThat(hitIds(f.query(id, quoted))).containsExactly(2);
      String ordinary =
          f.create(
              "ordinary-docs-only",
              "{mappings:{fields:{'a.b':{type:'string',indexOptions:'docs'}}}}");
      f.upsert(ordinary, doc);
      assertThat(
              assertThrows(StatusRuntimeException.class, () -> f.query(ordinary, phrase))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(
              assertThrows(StatusRuntimeException.class, () -> f.query(ordinary, quoted))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }
    try (var f = new Fixture(directory)) {
      f.ready(replay, 1);
      assertThat(hitIds(f.query(replay, phrase))).isEmpty();
      assertThat(hitIds(f.query(replay, quoted))).isEmpty();
      assertThat(hitIds(f.query(replay, "{phrase:{path:'a.b',query:'red'}}"))).containsExactly(1);
      assertThat(exportMappings(f, replay).getDefinitionJson()).contains("emptyPhrasePositions");
    }
  }

  @Test
  public void search_splitHighlightLayout_usesOneBudgetInBsonOrder() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "split-highlight-budget",
              ALIAS_TYPE_SETS.formatted("{type:'string',norms:'omit'}", "{type:'string'}"));
      String literalFirst = "{_id:1,'a.b':'qqqqq left',a:{b:'pppp right'}}";
      String nestedFirst = "{_id:2,a:{b:'pppp right'},'a.b':'qqqqq left'}";
      f.upsert(id, literalFirst);
      f.upsert(id, nestedFirst);
      String replay =
          f.create("split-highlight-budget-replay", exportMappings(f, id).getDefinitionJson());
      f.upsert(replay, literalFirst);
      f.upsert(replay, nestedFirst);
      String query =
          "{text:{path:'a.b',query:'left right'},highlight:" + "{path:'a.b',maxCharsToExamine:10}}";
      var expected = Map.of(1, List.of("left"), 2, List.of("right"));

      assertThat(highlightedTerms(f.query(id, query))).isEqualTo(expected);
      assertThat(highlightedTerms(f.query(replay, query))).isEqualTo(expected);
      assertThat(highlightedTerms(f.query(id, query.replace("10", "5"))))
          .isEqualTo(Map.of(1, List.of(), 2, List.of()));
      String onePassage =
          query.replace("maxCharsToExamine:10", "maxCharsToExamine:21,maxNumPassages:1");
      var capped = highlightedTerms(f.query(id, onePassage));
      assertThat(capped.get(1)).hasSize(1);
      assertThat(capped.get(2)).hasSize(1);
    }
  }

  @Test
  public void search_splitMultiHighlight_budgetOnlyExaminesStoredText() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "split-multi-budget",
              ALIAS_TYPE_SETS.formatted(
                  "{type:'string',multi:{exact:{type:'string',norms:'omit',store:false}}}",
                  "{type:'string',multi:{exact:{type:'string'}}}"));
      f.upsert(id, "{_id:1,'a.b':'qqqqq left',a:{b:'pppp right'}}");
      f.upsert(id, "{_id:2,a:{b:'pppp right'},'a.b':'qqqqq left'}");
      String query =
          """
          {text:{path:{value:'a.b',multi:'exact'},query:'left right'},
           highlight:{path:{value:'a.b',multi:'exact'},maxCharsToExamine:10}}
          """;

      assertThat(highlightedTerms(f.query(id, query)))
          .isEqualTo(Map.of(1, List.of("right"), 2, List.of("right")));
    }
  }

  private static List<Integer> hitIds(BsonDocument result) {
    return result.getArray("results").stream()
        .map(hit -> hit.asDocument().getNumber("_id").intValue())
        .toList();
  }

  private static Map<Integer, List<String>> highlightedTerms(BsonDocument result) {
    return result.getArray("results").stream()
        .map(BsonValue::asDocument)
        .collect(
            java.util.stream.Collectors.toMap(
                hit -> hit.getNumber("_id").intValue(),
                hit ->
                    hit.getArray("$searchHighlights").stream()
                        .flatMap(passage -> passage.asDocument().getArray("texts").stream())
                        .map(BsonValue::asDocument)
                        .filter(text -> text.getString("type").getValue().equals("hit"))
                        .map(text -> text.getString("value").getValue())
                        .toList(),
                (first, duplicate) -> {
                  throw new AssertionError("Duplicate document in highlight results");
                }));
  }

  @Test
  public void getIndexMappings_literalVectorUnderClosedAncestor_preservesOnlyLiteralHit()
      throws Exception {
    Similarity.load();
    String template =
        "{mappings:{dynamic:{typeSet:'d'},fields:{a:%s}},"
            + "typeSets:[{name:'d',types:[{type:'vector',similarity:'euclidean'}]}]}";
    var docs =
        List.of(
            "{_id:1,'a.b':" + bsonFloatVector(1, 0) + "}",
            "{_id:2,a:{b:" + bsonFloatVector(1, 0) + "}}");
    var queries = Map.of(exactVectorQuery("a.b", "[1,0]"), 1);
    try (var f = new Fixture(data())) {
      assertReplayQueries(
          f, "closed", template.formatted("{type:'document',dynamic:false}"), docs, queries);
      assertReplayQueries(f, "scalar", template.formatted("{type:'string'}"), docs, queries);
    }
  }

  @Test
  public void getIndexMappings_documentHiddenByDottedAlias_indexesVectorDescendants()
      throws Exception {
    Similarity.load();
    String schema =
        """
        {mappings:{dynamic:false,fields:{a:{type:'document',fields:{
          b:{type:'document',dynamic:{typeSet:'v'}}}},'a.b':%s}},
          typeSets:[{name:'v',types:[{type:'vector',similarity:'euclidean'}]}]}
        """;
    try (var f = new Fixture(data())) {
      for (String alias : List.of("string", "document")) {
        assertReplayQueries(
            f,
            alias,
            schema.formatted("{type:'" + alias + "'}"),
            List.of("{_id:1,a:{b:{x:" + bsonFloatVector(1, 0) + "}}}"),
            Map.of(exactVectorQuery("a.b.x", "[1,0]"), 1));
      }
    }
  }

  @Test
  public void getIndexMappings_literalStringAndAutocompleteAliases_acceptQueries()
      throws Exception {
    try (var f = new Fixture(data())) {
      var docs = List.of("{_id:1,'a.b':'snow day'}", "{_id:2,a:{b:'other'}}");
      assertReplayQueries(
          f,
          "completion",
          ALIAS_TYPE_SETS.formatted("{type:'autocomplete'}", "{type:'string'}"),
          docs,
          Map.of("{autocomplete:{path:'a.b',query:'sno'}}", 1));
      assertReplayQueries(
          f,
          "highlight",
          ALIAS_TYPE_SETS.formatted("{type:'string'}", "{type:'token'}"),
          docs,
          Map.of("{text:{path:'a.b',query:'snow'},highlight:{path:'a.b'}}", 1));
    }
  }

  @Test
  public void getIndexMappings_dynamicGeoAlias_acceptsGeoQueryBeforeAndAfterReplay()
      throws Exception {
    try (var f = new Fixture(data())) {
      assertReplayQueries(
          f,
          "geo",
          ALIAS_TYPE_SETS.formatted("{type:'geo',indexShapes:true}", "{type:'string'}"),
          List.of("{_id:1,'a.b':{type:'Point',coordinates:[1,1]}}", "{_id:2,a:{b:'green'}}"),
          Map.of(
              "{geoWithin:{path:'a.b',circle:{center:{type:'Point',coordinates:[1,1]},radius:5}}}",
                  1,
              "{text:{path:'a.b',query:'green'}}", 1));
    }
  }

  @Test
  public void getIndexMappings_distinctStringMultis_preservesEachAlias() throws Exception {
    String multi = "{type:'string',multi:{%s:{type:'string',analyzer:'lucene.keyword'}}}";
    try (var f = new Fixture(data())) {
      assertReplayQueries(
          f,
          "multis",
          ALIAS_TYPE_SETS.formatted(multi.formatted("lit"), multi.formatted("nest")),
          List.of("{_id:1,'a.b':'red apple'}", "{_id:2,a:{b:'green pear'}}"),
          Map.of(
              "{text:{path:{value:'a.b',multi:'lit'},query:'red apple'}}", 1,
              "{text:{path:{value:'a.b',multi:'nest'},query:'green pear'}}", 1,
              "{text:{path:{value:'a.b',multi:'lit'},query:'green pear'}}", 0));
    }
  }

  @Test
  public void getIndexMappings_dynamicBooleanSimilarity_preservesScores() throws Exception {
    try (var f = new Fixture(data())) {
      assertReplayQueries(
          f,
          "ranking",
          ALIAS_TYPE_SETS.formatted(
              "{type:'string',similarity:{type:'boolean'}}", "{type:'string'}"),
          List.of("{_id:1,x:'snow day today'}", "{_id:2,x:'snow snow snow'}"),
          Map.of("{text:{path:'x',query:'snow'}}", 2));
    }
  }

  @Test
  public void getIndexMappings_emptyKeyText_preservesTextAndExistence() throws Exception {
    try (var f = new Fixture(data())) {
      assertReplayQueries(
          f,
          "empty-key",
          MIXED_VECTOR_MAPPING,
          List.of("{_id:1,'':'snow'}", "{_id:2,'':null}"),
          Map.of("{text:{path:'',query:'snow'}}", 1, "{exists:{path:''}}", 2));
    }
  }

  private static void assertReplayQueries(
      Fixture f,
      String name,
      String definition,
      List<String> documents,
      Map<String, Integer> expectedHits)
      throws Exception {
    String original = f.create(name, definition);
    for (String doc : documents) {
      f.upsert(original, doc);
    }
    String replay = f.create(name + "-replay", exportMappings(f, original).getDefinitionJson());
    for (String doc : documents) {
      f.upsert(replay, doc);
    }
    expectedHits.forEach(
        (query, count) -> {
          var results = f.query(original, query).getArray("results");
          assertWithMessage(query).that(results).hasSize(count);
          assertThat(f.query(replay, query).getArray("results")).isEqualTo(results);
        });
  }

  @Test
  public void upsert_wrongDimensionBeforeValidAlias_preservesValidVectorAcrossReplay()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var id = f.create("dimension-alias", MIXED_VECTOR_MAPPING);
      String valid = bsonFloatVector(1, 0);
      String first = "{_id:1,a:{b:" + valid + "}}";
      String second = "{_id:2,'a.b':" + bsonFloatVector(1, 0, 0) + ",a:{b:" + valid + "}}";
      f.upsert(id, first);
      f.upsert(id, second);

      var fixed = f.create("dimension-static", exportMappings(f, id).getDefinitionJson());
      f.upsert(fixed, first);
      f.upsert(fixed, second);
      String query = exactVectorQuery("a.b", "[1,0]");
      var original = f.query(id, query).getArray("results");

      assertThat(original).hasSize(2);
      assertThat(f.query(fixed, query).getArray("results")).containsExactlyElementsIn(original);
    }
  }

  @Test
  public void getIndexMappings_aliasedEmbeddedRoots_preservesDistinctChildrenAfterRestart()
      throws Exception {
    assertDistinctEmbeddedChildren(
        """
        {mappings:{dynamic:{typeSet:'v'},fields:{'a.b':{type:'embeddedDocuments',dynamic:true},
            a:{type:'document',fields:{b:{type:'embeddedDocuments',dynamic:true}}}}},
         typeSets:[{name:'v',types:[{type:'vector',similarity:'euclidean'}]}]}
        """);
  }

  @Test
  public void getIndexMappings_aliasedEmbeddedRootsWithoutVectors_preservesDistinctChildren()
      throws Exception {
    assertDistinctEmbeddedChildren(
        """
        {mappings:{dynamic:false,fields:{'a.b':{type:'embeddedDocuments',dynamic:true},
            a:{type:'document',fields:{b:{type:'embeddedDocuments',dynamic:true}}}}}}
        """);
  }

  private void assertDistinctEmbeddedChildren(String definition) throws Exception {
    var directory = data();
    String id;
    try (var f = new Fixture(directory)) {
      id = f.create("embedded-aliases", definition);
      f.upsert(id, "{_id:1,'a.b':[{leftOnly:'snow'}]}");
      f.upsert(id, "{_id:2,a:{b:[{rightOnly:'rain'}]}}");
    }
    try (var f = new Fixture(directory)) {
      f.ready(id, 1);
      var fields =
          BsonDocument.parse(exportMappings(f, id).getMappingsJson()).getDocument("fields");
      assertThat(fields.getDocument("a.b").getDocument("fields").keySet())
          .containsExactly("leftOnly");
      assertThat(
              fields
                  .getDocument("a")
                  .getDocument("fields")
                  .getDocument("b")
                  .getDocument("fields")
                  .keySet())
          .containsExactly("rightOnly");
    }
  }

  @Test
  public void upsert_binaryAliases_preservesCandidateOrderOnReplay() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "binary-aliases",
              MIXED_VECTOR_MAPPING.replace(
                  "similarity:'euclidean'", "similarity:'euclidean',quantization:'binary'"));
      String valid = bsonFloatVector(1, 0, 0, 0, 0, 0, 0, 0);
      String invalid = bsonFloatVector(1, 0, 0);
      var docs =
          List.of(
              "{_id:1,'a.b':" + valid + "}",
              "{_id:2,a:{b:" + valid + "}}",
              "{_id:3,'a.b':" + invalid + ",a:{b:" + valid + "}}",
              "{_id:4,a:{b:" + valid + "},'a.b':" + invalid + "}",
              "{_id:5,'a.b':" + valid + ",a:{b:" + valid + "}}",
              "{_id:6,'a.b':" + bsonFloatVector(new float[16]) + ",a:{b:" + valid + "}}");
      for (var doc : docs) {
        f.upsert(id, doc);
      }
      var fixed = f.create("replayed-aliases", exportMappings(f, id).getDefinitionJson());
      for (var doc : docs) {
        f.upsert(fixed, doc);
      }

      var query = "{vectorSearch:{path:'a.b',exact:true,queryVector:[1,0,0,0,0,0,0,0],limit:10}}";
      var original = f.query(id, query).getArray("results");
      assertThat(original).hasSize(docs.size());
      assertThat(f.query(fixed, query).getArray("results")).containsExactlyElementsIn(original);
    }
  }

  @Test
  public void getIndexMappings_replacedLiteralVector_disappearsAcrossMergeAndRestart()
      throws Exception {
    Similarity.load();
    var directory = data();
    String id;
    try (var f = new Fixture(directory)) {
      id = f.create("retired-spelling", MIXED_VECTOR_MAPPING);
      var v = bsonFloatVector(1, 0);
      f.upsert(id, "{_id:1,'a.b':" + v + "}");
      f.upsert(id, "{_id:2,a:{b:" + v + "}}");
      f.upsert(id, "{_id:1}");
      assertOnlyNestedSpelling(f, id);
      try (var lease = f.runtime.reads().acquire(id, "")) {
        lease.index().getWriter().forceMerge(1);
      }
      assertOnlyNestedSpelling(f, id);
    }
    try (var f = new Fixture(directory)) {
      f.ready(id, 1);
      assertOnlyNestedSpelling(f, id);
    }
  }

  private static void assertOnlyNestedSpelling(Fixture f, String id) {
    var fields = BsonDocument.parse(exportMappings(f, id).getMappingsJson()).getDocument("fields");
    assertThat(fields.containsKey("a.b")).isFalse();
    assertThat(
            fields
                .getDocument("a")
                .getDocument("fields")
                .getDocument("b")
                .getString("type")
                .getValue())
        .isEqualTo("vector");
  }

  private static void assertSameSingleHit(Fixture f, String fixed, String dynamic, String query) {
    var results = f.query(dynamic, query).getArray("results");
    assertThat(results).hasSize(1);
    assertThat(f.query(fixed, query).getArray("results")).isEqualTo(results);
  }

  @Test
  public void upsert_invalidExplicitVectorBeforeValidDynamicAlias_indexesBothDocuments()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "original",
              "{mappings:{dynamic:{typeSet:'v'},fields:{'a.b':"
                  + "{type:'vector',numDimensions:2,similarity:'euclidean'}}},"
                  + "typeSets:[{name:'v',types:[{type:'vector',similarity:'euclidean'}]}]}");
      String query = exactVectorQuery("a.b", "[1,0]");
      f.upsert(
          id, "{_id:1,a:{b:" + bsonFloatVector(1, 0) + "},'a.b':" + bsonFloatVector(1, 0, 0) + "}");
      assertThat(f.query(id, query).getArray("results")).hasSize(1);
      f.upsert(
          id, "{_id:2,'a.b':" + bsonFloatVector(1, 0, 0) + ",a:{b:" + bsonFloatVector(1, 0) + "}}");
      assertThat(f.query(id, query).getArray("results")).hasSize(2);
    }
  }

  @Test
  public void getIndexMappings_aliasedNumericRepresentations_preservesFacetBuckets()
      throws Exception {
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "original",
              ALIAS_TYPE_SETS
                  .replace("{mappings:", "{numPartitions:2,mappings:")
                  .formatted("{type:'number',representation:'int64'}", "{type:'number'}"));
      var docs =
          List.of(
              "{_id:1,'a.b':1,g:1}",
              "{_id:2,a:{b:8},g:1}",
              "{_id:3,'a.b':2,a:{b:3},g:1}",
              "{_id:4,'a.b':2,a:{b:8},g:1}",
              "{_id:5,g:1}",
              "{_id:6,'a.b':-10}",
              "{_id:7,'a.b':1,a:{b:-8}}");
      for (var doc : docs) {
        f.upsert(id, doc);
      }
      var replay = f.create("replay", exportMappings(f, id).getDefinitionJson());
      for (var doc : docs) {
        f.upsert(replay, doc);
      }

      for (String name : List.of("original", "replay")) {
        String facet = "{type:'number',path:'a.b',boundaries:[0,5,10],default:'other'}";
        var buckets = facetBuckets(f, name, facet);
        assertThat(buckets.stream().map(b -> b.asDocument().getNumber("count").intValue()).toList())
            .containsExactly(4, 2, 2)
            .inOrder();
        var groups =
            facetBuckets(
                f,
                name,
                "{type:'number',path:'a.b',boundaries:[0,5,10],default:'other',"
                    + "aggregations:{documents:{type:'count'},total:{type:'sum',path:'g'}}}");
        assertThat(
                groups.stream().map(b -> b.asDocument().getNumber("documents").intValue()).toList())
            .containsExactly(4, 2, 2)
            .inOrder();
        var metrics =
            facetBuckets(
                    f,
                    name,
                    "{type:'number',path:'g',boundaries:[0,5],aggregations:{"
                        + "total:{type:'sum',path:'a.b'},mean:{type:'avg',path:'a.b'}}}")
                .getFirst()
                .asDocument();
        assertThat(metrics.getNumber("total").doubleValue()).isEqualTo(9);
        assertThat(metrics.getNumber("mean").doubleValue()).isEqualTo(4.5);
      }
    }
  }

  private static final String HIGH_PRECISION_FACET =
      "{type:'number',path:'a.b',boundaries:[9007199254740992.0,"
          + "NumberLong('9007199254740993'),NumberLong('9007199254740994')]}";

  @Test
  public void searchMeta_mixedNumericBoundaries_keepAdjacentInt64ValuesDistinct() throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "precision",
              ALIAS_TYPE_SETS.formatted(
                  "{type:'number',representation:'int64'}", "{type:'number'}"));
      f.upsert(id, "{_id:1,'a.b':NumberLong('9007199254740993')}");
      f.upsert(id, "{_id:2,a:{b:9007199254740992.0}}");
      var buckets = facetBuckets(f, "precision", HIGH_PRECISION_FACET);
      assertThat(buckets.stream().map(b -> b.asDocument().getNumber("count").intValue()).toList())
          .containsExactly(1, 1)
          .inOrder();
    }
  }

  @Test
  public void getIndexMappings_singleObservedNumericRepresentation_preservesExactBoundaries()
      throws Exception {
    try (var f = new Fixture(data())) {
      String mapping =
          ALIAS_TYPE_SETS.formatted("{type:'number',representation:'int64'}", "{type:'number'}");
      assertFacetReplay(
          f,
          "integers",
          mapping,
          List.of("{_id:1,'a.b':1}", "{_id:2,'a.b':2}", "{_id:3,'a.b':1}"),
          "{type:'number',path:'a.b',boundaries:[1.5,2.5],default:'other'}",
          List.of(1, 2));
      assertFacetReplay(
          f,
          "doubles",
          mapping,
          List.of("{_id:1,a:{b:9007199254740992.0}}"),
          HIGH_PRECISION_FACET,
          List.of(1, 0));
    }
  }

  @Test
  public void getIndexMappings_embeddedNumericAliases_countEachParentOncePerBucket()
      throws Exception {
    var flags = DynamicFeatureFlagRegistry.communityDefault();
    try (var f =
        new Fixture(
            StandaloneConfig.development(data(), 0),
            new io.grpc.Metadata(),
            FeatureFlags.communityDefaults(),
            flags)) {
      flags.updateDynamicFeatureFlags(
          List.of(enabledFlag(DynamicFeatureFlags.ENABLE_EMBEDDED_SCOPED_FACET)));
      String mapping =
          """
          {mappings:{fields:{items:{
                type:'embeddedDocuments',dynamic:{typeSet:'literal'},fields:{
            a:{type:'document',dynamic:{typeSet:'nested'}}}}}},typeSets:[
            {name:'literal',types:[{type:'vector',similarity:'euclidean'},
                  {type:'number',representation:'int64'}]},
            {name:'nested',types:[{type:'number'}]}]}
          """;
      assertFacetReplay(
          f,
          "embedded",
          mapping,
          List.of("{_id:1,items:[{'a.b':1},{a:{b:3}},{a:{b:8}}]}", "{_id:2,items:[{'a.b':7}]}"),
          "{type:'number',path:'items.a.b',boundaries:[0,5,10],"
              + "embeddedDocument:{path:'items',operator:{exists:{path:'items.a.b'}}}}",
          List.of(1, 2));
    }
  }

  private static void assertFacetReplay(
      Fixture fixture,
      String name,
      String definition,
      List<String> docs,
      String facet,
      List<Integer> counts)
      throws Exception {
    String original = fixture.create(name, definition);
    for (String doc : docs) {
      fixture.upsert(original, doc);
    }
    String replayName = name + "-replay";
    String replay =
        fixture.create(replayName, exportMappings(fixture, original).getDefinitionJson());
    for (String doc : docs) {
      fixture.upsert(replay, doc);
    }
    for (String index : List.of(name, replayName)) {
      assertWithMessage(index)
          .that(
              facetBuckets(fixture, index, facet).stream()
                  .map(b -> b.asDocument().getNumber("count").intValue())
                  .toList())
          .containsExactlyElementsIn(counts)
          .inOrder();
    }
  }

  private static BsonArray facetBuckets(Fixture fixture, String index, String facet) {
    String query = "{index:'%s',facet:{facets:{result:%s}}}".formatted(index, facet);
    return metadata(fixture.queries.searchMeta(metaRequest(query)))
        .getDocument("facet")
        .getDocument("result")
        .getArray("buckets");
  }

  @Test
  public void getIndexMappings_aliasedStringStorage_preservesHighlighting() throws Exception {
    try (var f = new Fixture(data())) {
      String template =
          "{type:'string',store:%s,multi:{exact:{"
              + "type:'string',store:true,analyzer:'lucene.keyword'}}}";
      var id =
          f.create(
              "original",
              ALIAS_TYPE_SETS.formatted(template.formatted(false), template.formatted(true)));
      var docs =
          List.of(
              "{_id:1,'a.b':'snow'}", "{_id:2,a:{b:'green'}}", "{_id:3,'a.b':'red',a:{b:'blue'}}");
      for (var doc : docs) {
        f.upsert(id, doc);
      }
      var replay = f.create("replay", exportMappings(f, id).getDefinitionJson());
      for (var doc : docs) {
        f.upsert(replay, doc);
      }
      String baseQuery = "{text:{path:'a.b',query:'green'},highlight:{path:'a.b'}}";
      var before = f.query(id, baseQuery).getArray("results");
      assertThat(before).hasSize(1);
      assertThat(f.query(replay, baseQuery).getArray("results")).isEqualTo(before);
      var mixedDocumentQuery = "{text:{path:'a.b',query:'blue'},highlight:{path:'a.b'}}";
      for (String index : List.of(id, replay)) {
        var mixedDoc =
            f.query(index, mixedDocumentQuery).getArray("results").getFirst().asDocument();
        assertThat(mixedDoc.getArray("$searchHighlights")).isNotEmpty();
        assertThat(mixedDoc.getArray("$searchHighlights").toString()).contains("blue");
        var hidden =
            f.query(index, "{text:{path:'a.b',query:'red'},highlight:{path:'a.b'}}")
                .getArray("results");
        assertThat(hidden).hasSize(1);
        assertThat(hidden.getFirst().asDocument().getArray("$searchHighlights")).isEmpty();
      }
      var multi = "{value:'a.b',multi:'exact'}";
      for (String term : List.of("snow", "green", "blue")) {
        String query =
            "{text:{path:%s,query:'%s'},highlight:{path:%s}}".formatted(multi, term, multi);
        var hits = f.query(id, query).getArray("results");
        assertThat(hits).hasSize(1);
        assertThat(hits.getFirst().asDocument().getArray("$searchHighlights")).isNotEmpty();
        assertThat(f.query(replay, query).getArray("results")).isEqualTo(hits);
      }
    }
  }

  @Test
  public void searchMeta_numericMetricOnLiteralAlias_matchesStaticReplay() throws Exception {
    try (var f = new Fixture(data())) {
      var id =
          f.create("original", ALIAS_TYPE_SETS.formatted("{type:'number'}", "{type:'string'}"));
      var docs = List.of("{_id:1,'a.b':2,bucket:1}", "{_id:2,a:{b:'snow'},bucket:1}");
      for (var doc : docs) {
        f.upsert(id, doc);
      }
      var replay = f.create("replay", exportMappings(f, id).getDefinitionJson());
      for (var doc : docs) {
        f.upsert(replay, doc);
      }
      String q =
          "{index:'%s',facet:{facets:{groups:{type:'number',path:'bucket',boundaries:[0,5],"
              + "aggregations:{total:{type:'sum',path:'a.b'}}}}}}";
      for (var name : List.of("replay", "original")) {
        var meta = metadata(f.queries.searchMeta(metaRequest(q.formatted(name))));
        var bucket =
            meta.getDocument("facet")
                .getDocument("groups")
                .getArray("buckets")
                .getFirst()
                .asDocument();
        assertThat(bucket.getNumber("total").doubleValue()).isEqualTo(2);
      }
    }
  }

  @Test
  public void getIndexFieldStats_observedEmptyVectorKey_reportsField() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var id = f.create("stats", MIXED_VECTOR_MAPPING);
      f.upsert(id, "{_id:1,'':" + bsonFloatVector(1, 0) + "}");
      assertThat(f.query(id, exactVectorQuery("", "[1,0]")).getArray("results")).hasSize(1);
      f.upsert(id, "{_id:2,'':{child:'green'}}");
      var fields = f.fieldStats(id, 100);
      assertThat(fields.getFieldsList().stream().map(field -> field.getPath()).toList())
          .contains("");
      var selected = f.fieldStats(id, 100, "");
      assertThat(selected.getFieldsCount()).isEqualTo(1);
      var emptyKey = selected.getFields(0);
      assertThat(emptyKey.getObserved()).isTrue();
      assertThat(emptyKey.getRepresentationsList().stream().map(r -> r.getMappingType()).toList())
          .contains("vector");
      String replay = f.create("stats-replay", exportMappings(f, id).getDefinitionJson());
      var child = f.fieldStats(replay, 100, ".child").getFieldsList();
      assertThat(child).hasSize(1);
      assertThat(child.getFirst().getConfigured()).isTrue();
    }
  }

  @Test
  public void search_functionScore_readsEachScalarAliasBeforeAndAfterReplay() throws Exception {
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "score",
              ALIAS_TYPE_SETS
                  .formatted("{type:'number',representation:'int64'}", "{type:'number'}")
                  .replace("fields:{a:", "fields:{tag:{type:'string'},a:"));
      var documents =
          List.of(
              "{_id:1,tag:'all','a.b':7}",
              "{_id:2,tag:'all',a:{b:9.0}}",
              "{_id:3,tag:'all'}",
              "{_id:4,tag:'all','a.b':[3,5]}",
              "{_id:5,tag:'all','a.b':11,a:{b:15.0}}",
              "{_id:6,tag:'all',a:{b:15.0},'a.b':11}");
      for (var document : documents) {
        f.upsert(id, document);
      }
      String replay = f.create("score-replay", exportMappings(f, id).getDefinitionJson());
      for (var document : documents) {
        f.upsert(replay, document);
      }
      String query =
          "{text:{path:'tag',query:'all',score:{function:{path:{value:'a.b',undefined:1}}}}}";

      var scoresByIndex = new ArrayList<Map<Integer, Double>>();
      for (String index : List.of(id, replay)) {
        var scores = new TreeMap<Integer, Double>();
        for (var hit : f.query(index, query).getArray("results")) {
          var result = hit.asDocument();
          scores.put(
              result.getNumber("_id").intValue(), result.getNumber("$searchScore").doubleValue());
        }
        scoresByIndex.add(scores);
      }
      var expected = Map.of(1, 7.0, 2, 9.0, 3, 1.0, 4, 1.0, 5, 11.0, 6, 11.0);
      for (String index : List.of(id, replay)) {
        var baseline = f.query(index, "{text:{path:'tag',query:'all'}}").getArray("results");
        var unboosted = new TreeMap<Integer, Double>();
        baseline.forEach(
            hit ->
                unboosted.put(
                    hit.asDocument().getInt32("_id").getValue(),
                    hit.asDocument().getNumber("$searchScore").doubleValue()));
        var boosted =
            f.query(index, "{text:{path:'tag',query:'all',score:{boost:{path:'a.b',undefined:1}}}}")
                .getArray("results");
        assertThat(boosted).hasSize(expected.size());
        boosted.forEach(
            hit -> {
              int doc = hit.asDocument().getInt32("_id").getValue();
              assertThat(hit.asDocument().getNumber("$searchScore").doubleValue())
                  .isWithin(1e-5)
                  .of(unboosted.get(doc) * expected.get(doc));
            });
      }
      assertThat(scoresByIndex).containsExactly(expected, expected).inOrder();
    }
  }

  @Test
  public void search_legacyNumericReplay_usesOriginalScoreColumnOnSparseData() throws Exception {
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "legacy-numeric",
              "{mappings:{fields:{tag:{type:'string'},a:{type:'document',fields:{b:{type:'number',"
                  + "representation:'int64',numericComparison:'legacyDouble'}}}}}}");
      f.upsert(id, "{_id:1,tag:'all',a:{b:7}}");
      var result =
          f.query(
              id,
              "{text:{path:'tag',query:'all',score:{function:{path:{value:'a.b',undefined:1}}}}}");
      assertThat(
              result
                  .getArray("results")
                  .getFirst()
                  .asDocument()
                  .getNumber("$searchScore")
                  .doubleValue())
          .isEqualTo(1.0);
      var mapping =
          BsonDocument.parse(exportMappings(f, id).getMappingsJson())
              .getDocument("fields")
              .getDocument("a")
              .getDocument("fields")
              .getDocument("b");
      assertThat(mapping.getString("numericComparison").getValue()).isEqualTo("legacyDouble");
    }
  }

  private static String createMixedPrecisionIndex(Fixture f, String name, int partitions)
      throws Exception {
    var definition =
        BsonDocument.parse(
            ALIAS_TYPE_SETS.formatted("{type:'number',representation:'int64'}", "{type:'number'}"));
    definition.append("numPartitions", new BsonInt32(partitions));
    var fields = definition.getDocument("mappings").getDocument("fields");
    fields.append("tag", BsonDocument.parse("{type:'string'}"));
    fields.append("tie", BsonDocument.parse("{type:'number',representation:'int64'}"));
    var id = f.create(name, definition.toJson());
    // With two partitions the writer routes BSON int32 IDs 1 and 3 to different partitions.
    f.upsert(id, "{_id:1,tag:'all','a.b':NumberLong('9007199254740993'),tie:1}");
    f.upsert(id, "{_id:3,tag:'all',a:{b:9007199254740992.0},tie:2}");
    return id;
  }

  @Test
  public void search_mixedNumericSort_comparesPrimaryKeyBeforeTiebreaker() throws Exception {
    try (var f = new Fixture(data())) {
      var orders = new ArrayList<List<Integer>>();
      for (int partitions : List.of(1, 2)) {
        var id = createMixedPrecisionIndex(f, "precision" + partitions, partitions);
        for (int direction : List.of(1, -1)) {
          var query =
              "{text:{query:'all',path:'tag'},sort:{'a.b':%d,tie:%d}}"
                  .formatted(direction, direction);
          var hits = f.query(id, query).getArray("results");
          orders.add(
              hits.stream().map(hit -> hit.asDocument().getNumber("_id").intValue()).toList());
        }
      }
      var ascending = List.of(3, 1);
      var descending = List.of(1, 3);
      assertThat(orders).containsExactly(ascending, descending, ascending, descending).inOrder();
    }
  }

  @Test
  public void searchMeta_mixedNumericMin_comparesValuesAcrossDocumentsExactly() throws Exception {
    try (var f = new Fixture(data())) {
      var actual = new ArrayList<BsonDocument>();
      for (int partitions : List.of(1, 2)) {
        String name = "extrema" + partitions;
        createMixedPrecisionIndex(f, name, partitions);
        var buckets =
            facetBuckets(
                f,
                name,
                "{type:'number',path:'tie',boundaries:[0,3],"
                    + "aggregations:{lo:{type:'min',path:'a.b'},hi:{type:'max',path:'a.b'}}}");
        var bucket = buckets.getFirst().asDocument();
        actual.add(new BsonDocument("lo", bucket.get("lo")).append("hi", bucket.get("hi")));
      }
      var expected =
          BsonDocument.parse("{lo:9007199254740992.0,hi:NumberLong('9007199254740993')}");
      assertThat(actual).containsExactly(expected, expected).inOrder();
    }
  }

  private static String exactVectorQuery(String path, String vector) {
    return "{vectorSearch:{path:'" + path + "',queryVector:" + vector + ",exact:true,limit:10}}";
  }

  private static String bsonFloatVector(float... values) {
    var binary = BsonVectorParser.encode(Vector.fromFloats(values, FloatVector.OriginalType.BSON));
    return "BinData(9,'" + java.util.Base64.getEncoder().encodeToString(binary.getData()) + "')";
  }

  @Test
  public void getIndexMappings_restart_recoversDynamicFieldsFromLucene() throws Exception {
    Path data = data();
    String id;
    String mappings;
    try (var f = new Fixture(data)) {
      id = f.create("persistent-mapping");
      f.upsert(id, "{_id:'a', nested:{value:17}}");
      mappings =
          f.catalog
              .getIndexMappings(GetIndexMappingsRequest.newBuilder().setIndexId(id).build())
              .getMappingsJson();
    }

    try (var f = new Fixture(data)) {
      f.ready(id, 1);

      assertThat(
              f.catalog
                  .getIndexMappings(GetIndexMappingsRequest.newBuilder().setIndexId(id).build())
                  .getMappingsJson())
          .isEqualTo(mappings);
    }
  }

  @Test
  public void getIndexMappings_invalidTargets_returnsGrpcErrors() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("mapping-errors");

      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.catalog.getIndexMappings(
                              GetIndexMappingsRequest.newBuilder().setIndexId("bad-id").build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.catalog.getIndexMappings(
                              GetIndexMappingsRequest.newBuilder()
                                  .setIndexId("507f1f77bcf86cd799439011")
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.catalog.getIndexMappings(
                              GetIndexMappingsRequest.newBuilder()
                                  .setIndexId(id)
                                  .setGenerationId("stale")
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.FAILED_PRECONDITION);
      var vector =
          f.catalog.createIndex(
              CreateIndexRequest.newBuilder()
                  .setName("vector-mapping")
                  .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                  .setDefinitionBson(
                      bson(
                          """
                          {fields:[{type:'vector',path:'v',numDimensions:3,similarity:'cosine'}]}
                          """))
                  .build());
      f.ready(vector.getIndexId(), 1);
      var vectorMappings =
          f.catalog.getIndexMappings(
              GetIndexMappingsRequest.newBuilder().setIndexId(vector.getIndexId()).build());
      assertThat(vectorMappings.getIndexType()).isEqualTo(IndexType.INDEX_TYPE_VECTOR_SEARCH);
      assertThat(
              BsonDocument.parse("{fields:" + vectorMappings.getVectorFieldsJson() + "}")
                  .getArray("fields")
                  .get(0)
                  .asDocument()
                  .getString("path")
                  .getValue())
          .isEqualTo("v");
      assertThat(vectorMappings.getMappingsJson()).isEmpty();
      f.catalog.dropIndex(
          DropIndexRequest.newBuilder().setIndexId(id).setExpectedRevision(1).build());
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.catalog.getIndexMappings(
                              GetIndexMappingsRequest.newBuilder().setIndexId(id).build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
    }
  }

  @Test
  public void push_upsertsAndDeletesOnlyTheSelectedIndex() throws Exception {
    try (var f = new Fixture(data())) {
      String first = f.create("first");
      String second = f.create("second");
      f.upsert(first, "{_id: 'a', title: 'coffee', privateField: 'not-stored'}");
      assertThat(f.results(first, "coffee").getArray("results")).hasSize(1);
      assertThat(f.results(second, "coffee").getArray("results")).isEmpty();
      f.upsert(first, "{_id: 'a', title: 'tea'}");
      assertThat(f.results(first, "coffee").getArray("results")).isEmpty();
      assertThat(f.results(first, "tea").getArray("results")).hasSize(1);
      var deleted =
          f.docs.delete(
              DeleteRequest.newBuilder()
                  .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
                  .setIndexId(first)
                  .addIdsBson(bson("{_id: 'a'}"))
                  .addIdsBson(bson("{_id: 'missing'}"))
                  .build());
      assertThat(deleted.getProcessedCount()).isEqualTo(2);
      assertThat(f.results(first, "tea").getArray("results")).isEmpty();
    }
  }

  @Test
  public void restart_preservesCommittedLuceneDataAndIndexDefinitionsOnly() throws Exception {
    Path data = data();
    String id;
    try (var f = new Fixture(data)) {
      id = f.create("persistent");
      f.docs.upsert(
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_COMMITTED)
              .addDocumentsBson(
                  bson("{_id: 'a', title: 'coffee', privateField: 'secret-content-marker'}"))
              .build());
    }
    try (var f = new Fixture(data)) {
      f.ready(id, 1);
      var result = f.results(id, "coffee").getArray("results");
      assertThat(result).hasSize(1);
      assertThat(result.get(0).asDocument().containsKey("storedSource")).isFalse();
      assertThat(f.catalog.listIndexes(ListIndexesRequest.getDefaultInstance()).getIndexesCount())
          .isEqualTo(1);
    }
    assertThat(Files.exists(data.resolve("standalone.sqlite"))).isFalse();
    assertThat(Files.readString(data.resolve("indexes.json")))
        .doesNotContain("secret-content-marker");
    try (var paths = Files.list(data)) {
      assertThat(paths.filter(Files::isRegularFile).map(p -> p.getFileName().toString()).toList())
          .containsExactly(
              "standalone.lock",
              "indexes.json",
              "standalone-owned-ids.json",
              "configJournal.json",
              "dynamicFeatureFlags.json");
    }
  }

  @Test
  public void restart_missingCatalog_preservesCommittedGenerationForRestore() throws Exception {
    Path directory = data();
    String id;
    String generation;
    try (var f = new Fixture(directory)) {
      id = f.create("persistent");
      generation = f.ready(id, 1).getGenerationId();
      f.docs.upsert(
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_COMMITTED)
              .addDocumentsBson(bson("{_id:'a',title:'coffee'}"))
              .build());
    }
    Path catalog = directory.resolve("indexes.json");
    Path backup = Files.move(catalog, this.folder.getRoot().toPath().resolve("backup.json"));
    var journal = Files.readString(directory.resolve("configJournal.json"));
    var ownership = Files.readString(directory.resolve("standalone-owned-ids.json"));

    var failure = assertThrows(IOException.class, () -> new Fixture(directory));

    assertThat(failure).hasMessageThat().contains("Missing indexes.json");
    assertThat(Files.readString(directory.resolve("configJournal.json"))).isEqualTo(journal);
    assertThat(Files.readString(directory.resolve("standalone-owned-ids.json")))
        .isEqualTo(ownership);
    Files.move(backup, catalog);
    try (var f = new Fixture(directory)) {
      assertThat(f.ready(id, 1).getGenerationId()).isEqualTo(generation);
      assertThat(f.results(id, "coffee").getArray("results")).hasSize(1);
    }
  }

  @Test
  public void standaloneLaunch_journalHasNonLocalGeneration_refusesBeforeRemovingData()
      throws Exception {
    Path directory = data();
    try (var fixture = new Fixture(directory)) {
      fixture.create("replicated-directory-fixture");
    }
    Files.move(directory.resolve("indexes.json"), directory.resolve("saved-indexes.json"));
    Files.move(
        directory.resolve("standalone-owned-ids.json"), directory.resolve("saved-ownership.json"));
    String journal = Files.readString(directory.resolve("configJournal.json"));

    var error =
        assertThrows(
            IOException.class,
            () -> new StandaloneRuntime(StandaloneConfig.development(directory, 0)));

    assertThat(error).hasMessageThat().contains("native mongot launcher");
    assertThat(Files.readString(directory.resolve("configJournal.json"))).isEqualTo(journal);
  }

  @Test
  public void sharedServices_nativeTls_doesNotLoadStandaloneCertificateFiles() throws Exception {
    var base = StandaloneConfig.development(data(), 0);
    var config =
        new StandaloneConfig(
            base.dataPath(),
            base.address(),
            base.documentLimits(),
            base.maxInFlightRequests(),
            base.maxInFlightBytes(),
            base.minFreeDiskBytes(),
            base.commitInterval(),
            base.refreshInterval(),
            base.maxRpcDuration(),
            Optional.of(
                new StandaloneConfig.Tls(
                    base.dataPath().resolve("unused.crt"), base.dataPath().resolve("unused.key"))),
            base.principals());

    try (var runtime = new StandaloneRuntime(config);
        var services = new StandaloneGrpcServer(runtime, true)) {
      assertThat(services.services()).hasSize(4);
    }
  }

  @Test
  public void mappingUpdate_startsEmptyAndRequiresReingestion() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("schema");
      f.upsert(id, "{_id: 'a', title: 'coffee'}");
      String oldGeneration = f.ready(id, 1).getGenerationId();
      f.catalog.updateIndex(
          UpdateIndexRequest.newBuilder()
              .setUpdateMode(
                  com.xgen.mongot.standalone.grpc.IndexUpdateMode.INDEX_UPDATE_MODE_REBUILD_EMPTY)
              .setIndexId(id)
              .setExpectedRevision(1)
              .setDefinitionBson(
                  bson("{mappings: {dynamic: false, fields: {title: {type: 'string'}}}}"))
              .build());
      var updated = f.ready(id, 2);
      assertThat(updated.getGenerationId()).isNotEqualTo(oldGeneration);
      assertThat(f.results(id, "coffee").getArray("results")).isEmpty();
      var stale =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.docs.upsert(
                      UpsertRequest.newBuilder()
                          .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
                          .setIndexId(id)
                          .setGenerationId(oldGeneration)
                          .addDocumentsBson(bson("{_id: 'a', title: 'coffee'}"))
                          .build()));
      assertThat(stale.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
      f.upsert(id, "{_id: 'a', title: 'coffee'}");
      assertThat(f.results(id, "coffee").getArray("results")).hasSize(1);
    }
  }

  @Test
  public void newIndex_neverBackfillsContentFromAnotherIndex() throws Exception {
    try (var f = new Fixture(data())) {
      String first = f.create("first");
      f.upsert(first, "{_id: 'a', title: 'coffee'}");
      String second = f.create("second");
      assertThat(f.results(second, "coffee").getArray("results")).isEmpty();
      f.catalog.dropIndex(
          DropIndexRequest.newBuilder().setIndexId(first).setExpectedRevision(1).build());
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.docs.upsert(
                              UpsertRequest.newBuilder()
                                  .setWriteConcern(
                                      DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
                                  .setIndexId(first)
                                  .addDocumentsBson(bson("{_id: 'a'}"))
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
      String replacement = f.create("first");
      assertThat(replacement).isNotEqualTo(first);
      assertThat(f.results(replacement, "coffee").getArray("results")).isEmpty();
    }
  }

  @Test
  public void validation_rejectsMalformedBatchBeforeWriting() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("validation");
      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.docs.upsert(
                      UpsertRequest.newBuilder()
                          .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
                          .setIndexId(id)
                          .addDocumentsBson(bson("{_id:'a',title:'coffee'}"))
                          .addDocumentsBson(bson("{title:'missing id'}"))
                          .build()));
      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(f.results(id, "coffee").getArray("results")).isEmpty();
      assertThat(
              assertThrows(
                      StatusRuntimeException.class,
                      () ->
                          f.docs.delete(
                              DeleteRequest.newBuilder()
                                  .setWriteConcern(
                                      DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
                                  .setIndexId(id)
                                  .addIdsBson(bson("{_id:'a',other:1}"))
                                  .build()))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }
  }

  @Test
  public void vectorSearch_streamingRange_returnsSortedPassingDocuments() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var index =
          f.catalog.createIndex(
              CreateIndexRequest.newBuilder()
                  .setName("streaming")
                  .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                  .setDefinitionBson(
                      bson(
                          "{fields:[{type:'vector',path:'v',numDimensions:3,"
                              + "similarity:'euclidean',quantization:'scalar'},"
                              + "{type:'filter',path:'price'}]}"))
                  .build());
      var id = index.getIndexId();
      f.ready(id, 1);
      f.upsert(id, "{_id:'far',v:[0.0,1.0,0.0],price:5}");
      f.upsert(id, "{_id:'excluded',v:[1.0,0.0,0.0],price:50}");
      f.upsert(id, "{_id:'near',v:[0.9,0.1,0.0],price:10}");
      String fields =
          "path:'v',queryVector:[1.0,0.0,0.0],limit:2,numCandidates:4,"
              + "filter:{price:{$lte:10}}";
      var request = QueryRequest.newBuilder().setIndexId(id);
      var baseline = f.queries.vectorSearch(request.setQueryBson(bson("{" + fields + "}")).build());
      var response =
          f.queries.vectorSearch(
              request.setQueryBson(bson("{" + fields + ",stream:true}")).build());

      var hits = new RawBsonDocument(response.getBatchBson().toByteArray()).getArray("results");
      assertThat(hits).hasSize(2);
      assertThat(hits.get(0).asDocument().getString("_id").getValue()).isEqualTo("near");
      assertThat(hits.get(1).asDocument().getString("_id").getValue()).isEqualTo("far");
      assertThat(hits)
          .isEqualTo(
              new RawBsonDocument(baseline.getBatchBson().toByteArray()).getArray("results"));
      var auto =
          f.queries.vectorSearch(
              request
                  .clone()
                  .setQueryBson(bson("{" + fields + ",stream:'auto'}"))
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_QUERY_PLANNER)
                  .build());
      var routing =
          new RawBsonDocument(auto.getExplainBson().toByteArray())
              .getDocument("streamStats")
              .getDocument("routing");
      assertThat(routing.getString("selected").getValue()).isEqualTo("classic");
      var segments = routing.getArray("segments");
      assertThat(segments).isNotEmpty();
      assertThat(
              segments.getValues().stream()
                  .map(v -> v.asDocument().getInt64("vectorCount").longValue())
                  .mapToLong(Long::longValue)
                  .sum())
          .isEqualTo(3);
      var capped =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries.vectorSearch(
                      request
                          .setQueryBson(bson("{" + fields + ",streaming:{maxCachedNodes:1}}"))
                          .build()));
      assertThat(capped.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(capped).hasMessageThat().contains("maxCachedNodes=1");
    }
  }

  @Test
  public void vectorStreams_partitionedStages_resumeAndRespectAutoLimit() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var vector =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("vec")
                      .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                      .setDefinitionBson(
                          bson(
                              "{numPartitions:2,storedSource:{include:['label']},"
                                  + "fields:[{type:'vector',path:'v',numDimensions:8,"
                                  + "similarity:'euclidean',quantization:'binary'}]}"))
                      .build())
              .getIndexId();
      f.ready(vector, 1);
      var search =
          f.create(
              "search",
              "{numPartitions:2,mappings:{dynamic:false,fields:{v:{type:'vector',"
                  + "numDimensions:8,similarity:'euclidean'}}}}");
      for (String id : java.util.List.of(vector, search)) {
        var docs =
            UpsertRequest.newBuilder()
                .setIndexId(id)
                .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE);
        for (int i = 1; i <= 17; i++) {
          docs.addDocumentsBson(bson("{_id:" + i + ",label:'item',v:[" + i + ",1.0,0,0,0,0,0,0]}"));
        }
        f.docs.upsert(docs.build());
        boolean vectorStage = id.equals(vector);
        for (String stream :
            List.of("stream:true", "limit:3,stream:'auto'", "stream:{lookaheadHits:3}")) {
          boolean auto = stream.contains("'auto'");
          @Var
          var stage =
              "{path:'v',queryVector:[1.0,1.0,0,0,0,0,0,0],numCandidates:3,"
                  + (vectorStage ? "returnStoredSource:true," : "")
                  + stream
                  + "}";
          if (!vectorStage) {
            stage = "{vectorSearch:" + stage + "}";
          }
          var request =
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(2)
                  .setQueryBson(bson(stage))
                  .setExplainVerbosityValue(
                      auto ? ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS.getNumber() : 0)
                  .build();
          @Var var page = vectorStage ? f.queries.vectorSearch(request) : f.queries.search(request);
          var seen = new java.util.HashSet<org.bson.BsonValue>();
          @Var int pages = 0;
          while (true) {
            var results =
                new RawBsonDocument(page.getBatchBson().toByteArray()).getArray("results");
            for (var hit : results) {
              var doc = hit.asDocument();
              assertThat(seen.add(doc.get("_id"))).isTrue();
              int delta = doc.getNumber("_id").intValue() - 1;
              String scoreField = vectorStage ? "$vectorSearchScore" : "$searchScore";
              assertThat(doc.getNumber(scoreField).doubleValue())
                  .isWithin(1e-6)
                  .of(1.0 / (1 + delta * delta));
              if (vectorStage) {
                assertThat(doc.getDocument("storedSource").getString("label").getValue())
                    .isEqualTo("item");
              }
            }
            pages++;
            assertThat(pages).isAtMost(20);
            if (page.getCursorId() == 0) {
              break;
            }
            page =
                f.queries.getMore(
                    GetMoreRequest.newBuilder()
                        .setCursorId(page.getCursorId())
                        .setBatchSize(2)
                        .build());
          }
          assertThat(seen).hasSize(auto ? 3 : 17);
          assertThat(pages).isGreaterThan(1);
        }
      }
    }
  }

  @Test
  public void killCursor_openEndedStreamWithSpill_reclaimsScratch() throws Exception {
    Similarity.load();
    Path root = streamScratch.getRoot().toPath().resolve("vector-spill");
    String scratchProperty = "mongot.vectorStream.scratchPath";
    String queueProperty = "mongot.vectorStream.queueEntries";
    String previousScratch = System.setProperty(scratchProperty, root.toString());
    String previousQueue = System.setProperty(queueProperty, "16");
    String owner = "cursor-owner-" + "a".repeat(32);
    String peer = "cursor-peer-" + "b".repeat(32);
    var principals =
        List.of(owner, peer).stream()
            .map(
                token ->
                    new StandaloneConfig.Principal(
                        token.equals(owner) ? "owner" : "peer",
                        com.xgen.mongot.standalone.catalog.LocalIndexCatalog.digest(
                            token.getBytes(java.nio.charset.StandardCharsets.US_ASCII)),
                        java.util.Set.of(StandaloneConfig.Role.values()),
                        java.util.Set.of("*")))
            .toList();
    try (var f =
        new Fixture(
            withPrincipals(StandaloneConfig.development(data(), 0), principals), bearer(owner))) {
      var id =
          f.create(
              "spill-and-kill",
              "{mappings:{dynamic:false,fields:{v:{type:'vector',"
                  + "numDimensions:2,similarity:'euclidean'}}}}");
      upsertStreamVectors(f, id, 128);
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setBatchSize(1)
              .setQueryBson(
                  bson("{vectorSearch:{path:'v',queryVector:[1,0],stream:{lookaheadHits:2}}}"))
              .build();
      var page = f.queries.search(request);
      long cursorId = page.getCursorId();
      assertThat(cursorId).isNotEqualTo(0);
      try (var paths = Files.walk(root)) {
        assertThat(paths.anyMatch(path -> path.getFileName().toString().endsWith(".bin"))).isTrue();
      }

      // Another authenticated principal can query this index, but cannot signal this lease.
      var other =
          QueryServiceGrpc.newBlockingStub(f.channel)
              .withInterceptors(
                  io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(bearer(peer)));
      var kill = KillCursorRequest.newBuilder().setCursorId(cursorId).build();
      assertThat(
              assertThrows(StatusRuntimeException.class, () -> other.killCursor(kill))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
      var more = GetMoreRequest.newBuilder().setCursorId(cursorId).setBatchSize(1).build();
      assertThat(f.queries.getMore(more).getCursorId()).isEqualTo(cursorId);
      f.queries.killCursor(kill);

      assertThat(f.hasOpenCursors(id)).isFalse();
      assertThat(
              assertThrows(StatusRuntimeException.class, () -> f.queries.getMore(more))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
      try (var paths = Files.list(root)) {
        assertThat(paths.map(path -> path.getFileName().toString()).toList())
            .containsExactly("owner.lock");
      }
    } finally {
      restoreSystemProperty(queueProperty, previousQueue);
      restoreSystemProperty(scratchProperty, previousScratch);
    }
  }

  private static void upsertStreamVectors(Fixture f, String id, int size) {
    var documents =
        UpsertRequest.newBuilder()
            .setIndexId(id)
            .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE);
    IntStream.range(0, size)
        .forEach(i -> documents.addDocumentsBson(bson("{_id:" + i + ",v:[" + (i + 1) + ",0]}")));
    f.docs.upsert(documents.build());
  }

  @Test
  public void search_unconfiguredScratch_deliversPreviouslySupportedStream() throws Exception {
    assertCompatibleStreamWithoutScratch(false);
  }

  @Test
  public void vectorSearch_unconfiguredScratch_deliversPreviouslySupportedStream()
      throws Exception {
    assertCompatibleStreamWithoutScratch(true);
  }

  private void assertCompatibleStreamWithoutScratch(boolean vectorStage) throws Exception {
    Similarity.load();
    // Scale down only the hot-queue threshold for this transport fixture. The reader test
    // crosses the actual production threshold. The old discovery budget fits all 512 vectors.
    String capacityKey = "mongot.vectorStream.queueEntries";
    String pathKey = "mongot.vectorStream.scratchPath";
    String previousCapacity = System.setProperty(capacityKey, "16");
    String previousPath = System.clearProperty(pathKey);
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, vectorStage, 1);
      upsertStreamVectors(f, id, 512);
      String criteria = "{path:'v',queryVector:[1,0],stream:true}";
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setBatchSize(31)
              .setQueryBson(bson(vectorStage ? criteria : "{vectorSearch:" + criteria + "}"))
              .build();
      @Var var page = vectorStage ? f.queries.vectorSearch(request) : f.queries.search(request);
      var ids = new ArrayList<Integer>();
      for (int pages = 0; pages < 513; pages++) {
        ids.addAll(hitIds(new RawBsonDocument(page.getBatchBson().toByteArray())));
        if (page.getCursorId() == 0) {
          break;
        }
        page =
            f.queries.getMore(
                GetMoreRequest.newBuilder()
                    .setCursorId(page.getCursorId())
                    .setBatchSize(31)
                    .build());
      }
      assertThat(page.getCursorId()).isEqualTo(0);
      assertThat(ids).containsExactlyElementsIn(IntStream.range(0, 512).boxed().toList());
      assertThat(f.hasOpenCursors(id)).isFalse();
    } finally {
      restoreSystemProperty(pathKey, previousPath);
      restoreSystemProperty(capacityKey, previousCapacity);
    }
  }

  private static String createStreamIndex(Fixture f, boolean vectorStage, int partitions)
      throws Exception {
    return createStreamIndex(f, vectorStage, partitions, false);
  }

  private static String createStreamIndex(
      Fixture f, boolean vectorStage, int partitions, boolean withFilters) throws Exception {
    if (!vectorStage) {
      return f.create(
          "stream-search",
          "{numPartitions:"
              + partitions
              + ",mappings:{dynamic:false,fields:{v:{type:'vector',numDimensions:2,"
              + "similarity:'euclidean'}"
              + (withFilters ? ",price:{type:'number'},tag:{type:'token'}" : "")
              + "}}}");
    }
    var id =
        f.catalog
            .createIndex(
                CreateIndexRequest.newBuilder()
                    .setName("stream-vector")
                    .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                    .setDefinitionBson(
                        bson(
                            "{numPartitions:"
                                + partitions
                                + ",fields:[{type:'vector',path:'v',numDimensions:2,"
                                + "similarity:'euclidean'}"
                                + (withFilters
                                    ? ",{type:'filter',path:'price'},{type:'filter',path:'tag'}"
                                    : "")
                                + "]}"))
                    .build())
            .getIndexId();
    f.ready(id, 1);
    return id;
  }

  private static QueryRequest streamRequest(String id, boolean vectorStage, String options) {
    String criteria = "{path:'v',queryVector:[1,0],stream:" + options + "}";
    return QueryRequest.newBuilder()
        .setIndexId(id)
        .setBatchSize(1)
        .setQueryBson(bson(vectorStage ? criteria : "{vectorSearch:" + criteria + "}"))
        .build();
  }

  @Test
  public void search_openEndedStreamWithTotalCount_countsBeyondFirstPage() throws Exception {
    assertOpenEndedTotal(1);
  }

  @Test
  public void searchMeta_deepCountOnRetiringReader_stopsInsidePinnedQuery() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 1, true);
      var docs =
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE);
      for (int i = 0; i < 512; i++) {
        docs.addDocumentsBson(bson("{_id:" + i + ",v:[1,0],price:" + i + "}"));
      }
      f.docs.upsert(docs.build());
      var request =
          metaRequest(
                  "{vectorSearch:{path:'v',queryVector:[1,0],stream:true,"
                      + "filter:{range:{path:'price',gte:250}}},count:{type:'total'}}")
              .toBuilder()
              .setTargetIndexId(id)
              .build();
      assertThat(
              metadata(f.queries.searchMeta(request))
                  .getDocument("count")
                  .getInt64("total")
                  .getValue())
          .isEqualTo(262);
      var retired = new AtomicBoolean();
      var completedQuery = new AtomicBoolean();
      captureSnapshot(
          f,
          id,
          (actual, observed) -> {
            Mockito.doAnswer(
                    call -> {
                      Runnable check = call.getArgument(0);
                      actual.setCancellationCheck(
                          () -> {
                            if (retired.compareAndSet(false, true)) {
                              f.runtime.reads().invalidate(id);
                            }
                            check.run();
                          });
                      return null;
                    })
                .when(observed)
                .setCancellationCheck(ArgumentMatchers.any());
            Mockito.doAnswer(
                    call -> {
                      var result =
                          actual.query(
                              call.getArgument(0),
                              call.getArgument(1),
                              call.getArgument(2),
                              call.getArgument(3));
                      completedQuery.set(true);
                      return result;
                    })
                .when(observed)
                .query(
                    ArgumentMatchers.any(),
                    ArgumentMatchers.any(),
                    ArgumentMatchers.any(),
                    ArgumentMatchers.any());
          });
      var error = assertThrows(StatusRuntimeException.class, () -> f.queries.searchMeta(request));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
      assertThat(retired.get()).isTrue();
      assertThat(f.hasOpenCursors(id)).isFalse();
      assertWithMessage("retired generation finished its pinned query")
          .that(completedQuery.get())
          .isFalse();
    }
  }

  @Test
  public void getMore_hitFitsOnlyWithoutFirstBatchMetadata_returnsHitForEitherPartitionLayout()
      throws Exception {
    assertHitFitsOnlyWithoutInitialMetadata(false);
  }

  @Test
  public void getMore_exactCountHitFitsOnlyWithoutMetadata_returnsHitForEitherPartitionLayout()
      throws Exception {
    assertHitFitsOnlyWithoutInitialMetadata(true);
  }

  private void assertHitFitsOnlyWithoutInitialMetadata(boolean exactCount) throws Exception {
    Similarity.load();
    String streamOptions =
        exactCount
            ? "stream:{initialScoreBudget:1,lookaheadHits:1,maxCachedNodes:1},"
                + "filter:{equals:{path:'price',value:0}}},count:{type:'total'}}"
            : "stream:true}}";
    try (var f = new Fixture(data())) {
      var manager = new NativeCursorManager(f.runtime.cursors());
      var options = new QueryCursorOptions(Optional.empty(), Optional.of(1), false);
      var flags = QueryOptimizationFlags.DEFAULT_OPTIONS;
      for (int partitions : List.of(2, 1)) {
        String name = "metadata-boundary-" + partitions;
        var id =
            f.create(
                name,
                "{numPartitions:"
                    + partitions
                    + ",storedSource:true,mappings:{fields:{price:{type:'number'},v:{type:'vector',"
                    + "numDimensions:2,similarity:'euclidean'}}}}");
        f.upsert(id, "{_id:0,v:[1,0],price:0,body:'" + "x".repeat(256) + "'}");
        if (exactCount) {
          f.upsert(id, "{_id:1,v:[2,0],price:1}");
        }
        var index = f.runtime.reads().resolve(id, "").getDefinition();
        var query =
            new CursorQuery.Search(
                SearchQuery.fromBson(
                    BsonDocument.parse(
                        "{index:'"
                            + name
                            + "',returnStoredSource:true,"
                            + "vectorSearch:{path:'v',queryVector:[1,0],"
                            + streamOptions),
                    flags));
        var control =
            manager.newCursor(
                index.getDatabase(),
                index.getLastObservedCollectionName(),
                index.getCollectionUuid(),
                Optional.empty(),
                query,
                options,
                flags,
                Optional.empty());
        var expected =
            manager.getNextBatch(control.cursorId, Bytes.ofMebi(1), options).batch.asArray();
        var measured = BsonArrayBuilder.unlimited();
        assertThat(expected).hasSize(1);
        assertThat(measured.append((RawBsonDocument) expected.getFirst())).isTrue();
        var limit =
            measured
                .getDataSize()
                .add(MongotCursorBatch.calculateEmptyBatchSize(Optional.empty(), Optional.empty()));
        var cursor =
            manager.newCursor(
                index.getDatabase(),
                index.getLastObservedCollectionName(),
                index.getCollectionUuid(),
                Optional.empty(),
                query,
                options,
                flags,
                Optional.empty());
        var initialBytes =
            limit.subtract(
                MongotCursorBatch.calculateEmptyBatchSize(
                    Optional.of(new Variables(cursor.metaResults).toRawBson()), Optional.empty()));
        assertThat(initialBytes.toBytes()).isLessThan(measured.getDataSize().toBytes());

        var first = manager.getNextBatch(cursor.cursorId, initialBytes, options);
        assertThat(first.batch.asArray()).isEmpty();
        assertThat(first.exhausted).isFalse();
        var factory =
            new GetMoreCommand.Factory(
                manager, limit, new MetricsFactory("test", new SimpleMeterRegistry()));
        var result = factory.create(BsonDocument.parse("{getMore:" + cursor.cursorId + "}")).run();

        assertThat(result.getDocument("cursor").getArray("nextBatch")).isEqualTo(expected);
        assertThat(f.hasOpenCursors(id)).isFalse();
      }
    }
  }

  @Test
  public void getMore_nativeDeepStreamWithOversizedStoredSource_retiresCursor() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var manager = new NativeCursorManager(f.runtime.cursors());
      var getMore =
          new GetMoreCommand.Factory(
              manager, Bytes.ofBytes(2048), new MetricsFactory("test", new SimpleMeterRegistry()));
      for (int partitions : List.of(1, 2)) {
        String name = "oversized-radial-" + partitions;
        var id =
            f.create(
                name,
                "{numPartitions:"
                    + partitions
                    + ",storedSource:true,mappings:{fields:{v:{type:'vector',numDimensions:2,"
                    + "similarity:'euclidean'}}}}");
        f.upsert(id, "{_id:0,v:[1,0]}");
        f.upsert(id, "{_id:1,v:[2,0],body:'" + "x".repeat(4096) + "'}");
        var index = f.runtime.reads().resolve(id, "").getDefinition();
        var flags = QueryOptimizationFlags.DEFAULT_OPTIONS;
        var query =
            SearchQuery.fromBson(
                BsonDocument.parse(
                    "{index:'"
                        + name
                        + "',returnStoredSource:true,"
                        + "vectorSearch:{path:'v',queryVector:[1,0],stream:true}}"),
                flags);
        var options = new QueryCursorOptions(Optional.empty(), Optional.of(1), false);
        var cursor =
            manager.newCursor(
                index.getDatabase(),
                index.getLastObservedCollectionName(),
                index.getCollectionUuid(),
                Optional.empty(),
                new CursorQuery.Search(query),
                options,
                flags,
                Optional.empty());
        var first = manager.getNextBatch(cursor.cursorId, Bytes.ofBytes(1024), options);
        assertThat(first.batch.asArray()).hasSize(1);
        assertThat(first.exhausted).isFalse();
        var args =
            BsonDocument.parse("{getMore:" + cursor.cursorId + ",cursorOptions:{batchSize:1}}");
        var response = getMore.create(args).run();
        var retry = getMore.create(args).run();

        assertWithMessage("native getMore for %s partitions: %s", partitions, response)
            .that(response.getNumber("ok").intValue())
            .isEqualTo(0);
        assertThat(response.getString("errmsg").getValue()).contains("BSON size limit");
        assertThat(retry.getNumber("ok").intValue()).isEqualTo(0);
        assertThat(retry.getString("errmsg").getValue()).contains("cursorId:");
        assertThat(f.hasOpenCursors(id)).isFalse();
      }
    }
  }

  @Test
  public void getMore_zeroBatchWithExpiredNativeDeadline_retiresStream() throws Exception {
    Similarity.load();
    for (int partitions : List.of(1, 2)) {
      try (var f = new Fixture(data().resolve("deadline-" + partitions))) {
        String id = createStreamIndex(f, true, partitions);
        upsertStreamVectors(f, id, 32);
        var index = f.runtime.reads().resolve(id, "").getDefinition();
        var query =
            f.runtime.materializeVectorQuery(
                VectorSearchQuery.fromBson(
                    BsonDocument.parse(
                        "{index:'stream-vector',path:'v',queryVector:[1,0],stream:true}")),
                index);
        var manager = new NativeCursorManager(f.runtime.cursors());
        var options = new QueryCursorOptions(Optional.empty(), Optional.of(16), false);
        var factory =
            new GetMoreCommand.Factory(
                manager, Bytes.ofMebi(1), new MetricsFactory("test", new SimpleMeterRegistry()));
        long deadline = System.currentTimeMillis() + 2000;
        var cursor =
            manager.newCursor(
                index.getDatabase(),
                index.getLastObservedCollectionName(),
                index.getCollectionUuid(),
                Optional.empty(),
                new CursorQuery.Vector(
                    query, QueryExecutionContext.withDeadline(Optional.of(deadline))),
                options,
                QueryOptimizationFlags.DEFAULT_OPTIONS,
                Optional.empty());
        var first = manager.getNextBatch(cursor.cursorId, Bytes.ofBytes(256), options);
        assertThat(first.batch.asArray()).isNotEmpty();
        assertThat(first.batch.asArray().size()).isLessThan(16);
        assertThat(first.exhausted).isFalse();
        var pause =
            BsonDocument.parse("{getMore:" + cursor.cursorId + ",cursorOptions:{batchSize:0}}");
        assertThat(factory.create(pause).run().getDocument("cursor").getArray("nextBatch"))
            .isEmpty();
        Thread.sleep(Math.max(0, deadline - System.currentTimeMillis() + 1));

        assertThat(factory.create(pause).run().getString("codeName").getValue())
            .isEqualTo("MaxTimeMSExpired");
        assertThat(factory.create(pause).run().getString("errmsg").getValue())
            .contains("cursorId:");
        assertThat(f.hasOpenCursors(id)).isFalse();
      }
    }
  }

  @Test
  public void search_deepStreamWithExactEmptyCount_respectsOneNodeBudget() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 1, true);
      var docs =
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE);
      for (int i = 0; i < 32; i++) {
        docs.addDocumentsBson(bson("{_id:" + i + ",v:[1,0],tag:'red'}"));
      }
      assertThat(f.docs.upsert(docs.build()).getIndexedCount()).isEqualTo(32);
      String body =
          "{vectorSearch:{path:'v',queryVector:[1,0],stream:{maxCachedNodes:1},"
              + "filter:{in:{path:'tag',value:['green','purple']}}},count:{type:'total'}}";
      var meta = f.queries.searchMeta(metaRequest(body).toBuilder().setTargetIndexId(id).build());
      assertThat(metadata(meta).getDocument("count").getInt64("total").getValue()).isEqualTo(0);

      var page =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(1)
                  .setQueryBson(bson(body))
                  .build());
      assertThat(totalCount(page)).isEqualTo(0);
      assertStreamMatches(f, false, page, new BitSet(), 1);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_deepSparseStringInWithLowerBound_returnsBothPages() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 1, true);
      var docs =
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .addDocumentsBson(bson("{_id:0,v:[1,0],tag:'z'}"))
              .addDocumentsBson(bson("{_id:1,v:[2,0],tag:'z'}"))
              .addDocumentsBson(bson("{_id:2,tag:'a'}"));
      f.docs.upsert(docs.build());
      String body =
          "{vectorSearch:{path:'v',queryVector:[1,0],stream:true,"
              + "filter:{in:{path:'tag',value:['a','z']}}},count:{type:'lowerBound'}}";
      var meta = f.queries.searchMeta(metaRequest(body).toBuilder().setTargetIndexId(id).build());
      var page =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(1)
                  .setQueryBson(bson(body))
                  .build());

      assertThat(metadata(meta).getDocument("count").getInt64("lowerBound").getValue())
          .isEqualTo(2);
      assertThat(page.getCursorId()).isNotEqualTo(0);
      assertCompleteStream(f, false, page, 2, 1);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_deepStreamWithOneExactMatch_finishesAtDiscoveryCap() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 1, true);
      f.upsert(id, "{_id:0,v:[1,0],price:0}");
      f.upsert(id, "{_id:1,v:[2,0],price:1}");
      f.upsert(id, "{_id:2,v:[3,0],price:2}");
      var request = QueryRequest.newBuilder().setIndexId(id).setBatchSize(1);
      String body =
          "{vectorSearch:{path:'v',queryVector:[1,0],filter:{equals:{path:'price',value:0}},"
              + "%s},count:{type:'total'}}";
      var exact =
          f.queries.search(
              request.setQueryBson(bson(body.formatted("exact:true,limit:5"))).build());
      assertThat(totalCount(exact)).isEqualTo(1);
      var expected = new BitSet();
      expected.set(0);
      assertStreamMatches(f, false, exact, expected, 1);
      var stream = "stream:{initialScoreBudget:1,lookaheadHits:1,maxCachedNodes:1}";

      var page = f.queries.search(request.setQueryBson(bson(body.formatted(stream))).build());

      assertThat(totalCount(page)).isEqualTo(1);
      assertStreamMatches(f, false, page, expected, 1);
      assertThat(page.getCursorId()).isEqualTo(0);

      var incomplete =
          f.queries.search(
              request
                  .setQueryBson(
                      bson(
                          "{vectorSearch:{path:'v',queryVector:[1,0],"
                              + stream
                              + "},count:{type:'total'}}"))
                  .build());
      assertThat(totalCount(incomplete)).isEqualTo(3);
      assertThat(incomplete.getCursorId()).isNotEqualTo(0);
      var error =
          assertThrows(
              StatusRuntimeException.class,
              () -> f.queries.getMore(streamPage(incomplete.getCursorId(), 1)));
      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(error).hasMessageThat().contains("maxCachedNodes=1");
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_deepNumericInFilter_matchesExactSearchAndMetadata() throws Exception {
    assertDeepCompoundFilter("{in:{path:'price',value:[2,4,6]}}", false);
  }

  @Test
  public void vectorSearch_deepNumericInFilter_matchesExactSearchAcrossPages() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, true, 2, true);
      f.upsert(id, "{_id:0,v:[1,0],price:18}");
      f.upsert(id, "{_id:1,v:[2,0],price:[7,18]}");
      f.upsert(id, "{_id:2,v:[3,0],price:30}");
      f.upsert(id, "{_id:3,price:7}");
      var expected = new BitSet();
      expected.set(0, 2);
      String query = "{path:'v',queryVector:[1,0],filter:{price:{$in:[7,18]}},%s}";
      var request = QueryRequest.newBuilder().setIndexId(id).setBatchSize(1);
      var exact =
          f.queries.vectorSearch(
              request.setQueryBson(bson(query.formatted("exact:true,limit:4"))).build());
      assertStreamMatches(f, true, exact, expected, 1);

      var stream =
          f.queries.vectorSearch(
              request.setQueryBson(bson(query.formatted("stream:true"))).build());

      assertStreamMatches(f, true, stream, expected, 1);
    }
  }

  @Test
  public void search_firstBatchLargerThanDiscoveryCap_deliversBufferedHitBeforeCapError()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 1);
      upsertStreamVectors(f, id, 3);
      var request =
          streamRequest(id, false, "{initialScoreBudget:1,lookaheadHits:1,maxCachedNodes:1}");
      var control = f.queries.search(request);
      var expected = hitIds(new RawBsonDocument(control.getBatchBson().toByteArray()));
      assertThat(expected).hasSize(1);
      f.queries.killCursor(
          KillCursorRequest.newBuilder().setCursorId(control.getCursorId()).build());

      var first =
          f.queries.search(
              request.toBuilder()
                  .setBatchSize(2)
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS)
                  .build());

      assertThat(hitIds(new RawBsonDocument(first.getBatchBson().toByteArray())))
          .isEqualTo(expected);
      var stats =
          new RawBsonDocument(first.getExplainBson().toByteArray()).getDocument("streamStats");
      assertThat(stats.getInt32("totalDistinctScored").getValue()).isEqualTo(1);
      var segment = stats.getArray("segments").getFirst().asDocument();
      assertThat(segment.getInt32("deliveredCandidates").getValue()).isEqualTo(1);
      assertThat(stats.containsKey("candidateCollectionMillis")).isTrue();
      assertThat(first.getCursorId()).isNotEqualTo(0L);
      var error =
          assertThrows(
              StatusRuntimeException.class,
              () -> f.queries.getMore(streamPage(first.getCursorId(), 1)));
      assertThat(error).hasMessageThat().contains("maxCachedNodes=1");
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_partitionedDiscoveryCap_deliversBothBufferedHeadsBeforeError()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 2);
      upsertStreamVectors(f, id, 32);
      var request =
          streamRequest(id, false, "{initialScoreBudget:1,lookaheadHits:1,maxCachedNodes:1}")
              .toBuilder()
              .setBatchSize(3)
              .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS)
              .build();

      var first = f.queries.search(request);

      assertThat(hitIds(new RawBsonDocument(first.getBatchBson().toByteArray()))).hasSize(2);
      var partitionExplain =
          new RawBsonDocument(first.getExplainBson().toByteArray())
              .getArray("indexPartitionExplain");
      var delivered =
          partitionExplain.stream()
              .map(partition -> partition.asDocument().getDocument("streamStats"))
              .map(stats -> stats.getArray("segments").getFirst().asDocument())
              .map(segment -> segment.getInt32("deliveredCandidates").getValue())
              .toList();
      assertThat(delivered).containsExactly(1, 1);
      assertThat(first.getCursorId()).isNotEqualTo(0L);
      var error =
          assertThrows(
              StatusRuntimeException.class,
              () -> f.queries.getMore(streamPage(first.getCursorId(), 1)));
      assertThat(error).hasMessageThat().contains("maxCachedNodes=1");
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_partitionedDiscoveryCapWithEmptySibling_deliversSurvivingHit()
      throws Exception {
    assertPartitionedCapWithEmptySibling(false);
  }

  @Test
  public void vectorSearch_partitionedDiscoveryCapWithEmptySibling_deliversSurvivingHit()
      throws Exception {
    assertPartitionedCapWithEmptySibling(true);
  }

  private void assertPartitionedCapWithEmptySibling(boolean vectorStage) throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, vectorStage, 2, true);
      var docs =
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE);
      for (int i = 0; i < 64; i++) {
        docs.addDocumentsBson(bson("{_id:" + i + ",v:[" + (i + 1) + ",0],price:" + i + "}"));
      }
      assertThat(f.docs.upsert(docs.build()).getIndexedCount()).isEqualTo(64);
      String criteria =
          "{path:'v',queryVector:[1,0],"
              + "stream:{initialScoreBudget:1,lookaheadHits:1,maxCachedNodes:1}%s}";
      String body = vectorStage ? criteria : "{vectorSearch:" + criteria + "}";
      var request = QueryRequest.newBuilder().setIndexId(id).setBatchSize(3);
      var control = request.setQueryBson(bson(body.formatted(""))).build();
      var both = vectorStage ? f.queries.vectorSearch(control) : f.queries.search(control);
      var heads = hitIds(new RawBsonDocument(both.getBatchBson().toByteArray()));
      assertThat(heads).hasSize(2);
      f.queries.killCursor(KillCursorRequest.newBuilder().setCursorId(both.getCursorId()).build());

      for (int dropped : heads) {
        String filter =
            vectorStage
                ? ",filter:{price:{$ne:" + dropped + "}}"
                : ",filter:{compound:{mustNot:[{equals:{path:'price',value:" + dropped + "}}]}}";
        var filtered = request.setQueryBson(bson(body.formatted(filter))).build();
        var first = vectorStage ? f.queries.vectorSearch(filtered) : f.queries.search(filtered);
        assertThat(hitIds(new RawBsonDocument(first.getBatchBson().toByteArray())))
            .containsExactlyElementsIn(heads.stream().filter(hit -> hit != dropped).toList());
        assertThat(first.getCursorId()).isNotEqualTo(0);
        var next = streamPage(first.getCursorId(), 1);
        var error = assertThrows(StatusRuntimeException.class, () -> f.queries.getMore(next));
        assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(error).hasMessageThat().contains("maxCachedNodes=1");
        assertThat(
                assertThrows(StatusRuntimeException.class, () -> f.queries.getMore(next))
                    .getStatus()
                    .getCode())
            .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(f.hasOpenCursors(id)).isFalse();
      }

      String neither =
          vectorStage
              ? ",filter:{price:{$nin:" + heads + "}}"
              : ",filter:{compound:{mustNot:[{in:{path:'price',value:" + heads + "}}]}}";
      var filtered = request.setQueryBson(bson(body.formatted(neither))).build();
      var error =
          assertThrows(
              StatusRuntimeException.class,
              () -> {
                if (vectorStage) {
                  f.queries.vectorSearch(filtered);
                } else {
                  f.queries.search(filtered);
                }
              });
      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(error).hasMessageThat().contains("maxCachedNodes=1");
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_deepNumericInWithRequiredTermAndExplain_matchesExactSearch() throws Exception {
    assertDeepCompoundFilter(
        "{compound:{filter:[{in:{path:'price',value:[1,2,4,6,7]}},"
            + "{equals:{path:'tag',value:'blue'}}]}}",
        true);
  }

  @Test
  public void search_deepCompoundFilterWithExecutionStats_matchesOrdinarySearch() throws Exception {
    assertDeepCompoundFilter(
        "{compound:{filter:[{equals:{path:'tag',value:'blue'}},{range:{path:'price',gte:1}}]}}",
        true);
  }

  @Test
  public void search_deepRequiredAndExcludedFilter_matchesExactSearch() throws Exception {
    assertDeepCompoundFilter(
        "{compound:{filter:[{equals:{path:'tag',value:'blue'}}],"
            + "mustNot:[{equals:{path:'price',value:0}}]}}",
        false);
  }

  private void assertDeepCompoundFilter(String filter, boolean explain) throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 1, true);
      var docs =
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE);
      for (int i = 0; i < 8; i++) {
        docs.addDocumentsBson(
            bson(
                "{_id:"
                    + i
                    + ",v:["
                    + (i + 1)
                    + ",0],price:"
                    + i
                    + ",tag:'"
                    + (i % 2 == 0 ? "blue" : "red")
                    + "'}"));
      }
      assertThat(f.docs.upsert(docs.build()).getIndexedCount()).isEqualTo(8);
      var expected = new BitSet();
      IntStream.of(2, 4, 6).forEach(expected::set);
      String body =
          "{vectorSearch:{path:'v',queryVector:[1,0],%s,filter:"
              + filter
              + "},count:{type:'total'}}";
      var request = QueryRequest.newBuilder().setIndexId(id).setBatchSize(2);
      var control =
          f.queries.search(
              request
                  .setQueryBson(
                      bson(body.formatted(explain ? "stream:true" : "exact:true,limit:8")))
                  .build());
      assertThat(totalCount(control)).isEqualTo(expected.cardinality());
      assertStreamMatches(f, false, control, expected, 2);

      var bodyWithStream = body.formatted("stream:true");
      var meta = metaRequest(bodyWithStream).toBuilder().setTargetIndexId(id);
      if (explain) {
        meta.setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS);
        request.setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS);
      }
      var failures = new ArrayList<String>();
      try {
        var page = f.queries.search(request.setQueryBson(bson(bodyWithStream)).build());
        assertThat(totalCount(page)).isEqualTo(expected.cardinality());
        assertStreamMatches(f, false, page, expected, 2);
      } catch (StatusRuntimeException failure) {
        failures.add("Search: " + failure.getStatus());
      }
      try {
        var result = metadata(f.queries.searchMeta(meta.build()));
        assertThat(result.getDocument("count").getInt64("total").getValue())
            .isEqualTo(expected.cardinality());
      } catch (StatusRuntimeException failure) {
        failures.add("SearchMeta: " + failure.getStatus());
      }
      assertThat(f.hasOpenCursors(id)).isFalse();
      assertThat(failures).isEmpty();
    }
  }

  @Test
  public void search_deepStreamScoreDetails_matchReturnedScoresAcrossPages() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 1);
      upsertStreamVectors(f, id, 3);
      var query = bson("{vectorSearch:{path:'v',queryVector:[1,0],stream:true},scoreDetails:true}");
      var first =
          f.queries.search(
              QueryRequest.newBuilder().setIndexId(id).setBatchSize(2).setQueryBson(query).build());
      assertThat(first.getCursorId()).isNotEqualTo(0);
      var last = f.queries.getMore(streamPage(first.getCursorId(), 2));
      var ids = new ArrayList<Integer>();
      for (var page : List.of(first, last)) {
        for (var result :
            new RawBsonDocument(page.getBatchBson().toByteArray()).getArray("results")) {
          var hit = result.asDocument();
          int doc = hit.getInt32("_id").getValue();
          ids.add(doc);
          double score = hit.getNumber("$searchScore").doubleValue();
          assertThat(score).isEqualTo((double) (1f / (1 + doc * doc)));
          assertThat(hit.getDocument("$searchScoreDetails").getNumber("value").doubleValue())
              .isEqualTo(score);
        }
      }
      assertThat(ids).containsExactly(0, 1, 2);
      assertThat(last.getCursorId()).isEqualTo(0);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void search_queryPlannerOnCappedDeepStream_doesNotSpendDiscoveryBudget() throws Exception {
    assertDeepPlannerOnly(false);
  }

  @Test
  public void vectorSearch_queryPlannerOnCappedDeepStream_doesNotSpendDiscoveryBudget()
      throws Exception {
    assertDeepPlannerOnly(true);
  }

  private void assertDeepPlannerOnly(boolean vectorStage) throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, vectorStage, 1);
      upsertStreamVectors(f, id, 16);
      String criteria = "{path:'v',queryVector:[1,0],stream:{maxCachedNodes:1}}";
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(bson(vectorStage ? criteria : "{vectorSearch:" + criteria + "}"))
              .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_QUERY_PLANNER);
      for (int batchSize : List.of(1, 8)) {
        var explain = request.setBatchSize(batchSize).build();
        var plan = vectorStage ? f.queries.vectorSearch(explain) : f.queries.search(explain);
        var stats =
            new RawBsonDocument(plan.getExplainBson().toByteArray()).getDocument("streamStats");
        assertThat(stats.getBoolean("openEnded").getValue()).isTrue();
        assertThat(stats.getInt32("maxCachedNodes").getValue()).isEqualTo(1);
        assertThat(stats.containsKey("segments")).isFalse();
        assertThat(new RawBsonDocument(plan.getBatchBson().toByteArray()).getArray("results"))
            .isEmpty();
        assertThat(plan.getCursorId()).isEqualTo(0);
        assertThat(f.hasOpenCursors(id)).isFalse();
      }
    }
  }

  @Test
  public void searchMeta_vectorPlannerWithTotalCount_returnsOnlyPlan() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 2, true);
      f.upsert(id, "{_id:0,v:[1,0],price:18}");
      f.upsert(id, "{_id:1,v:[2,0],price:7}");
      f.upsert(id, "{_id:2,price:18}");
      String body =
          "{index:'stream-search',vectorSearch:{path:'v',queryVector:[1,0],"
              + "stream:{maxCachedNodes:1},filter:{equals:{path:'price',value:18}}},"
              + "count:{type:'total'}}";
      var request = metaRequest(body).toBuilder().setTargetIndexId(id);
      var planner =
          request.clone().setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_QUERY_PLANNER);

      var plan = f.queries.searchMeta(planner.build());

      assertThat(plan.getMetadataBson().isEmpty()).isTrue();
      assertThat(plan.getExplainBson().isEmpty()).isFalse();
      assertThat(
              metadata(f.queries.searchMeta(request.build()))
                  .getDocument("count")
                  .getInt64("total")
                  .getValue())
          .isEqualTo(1);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void searchMeta_oversizedDeepBudget_matchesSearchValidation() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 1);
      upsertStreamVectors(f, id, 8);
      var accepted = new ArrayList<String>();
      for (String budget : List.of("initialScoreBudget:65537", "lookaheadHits:10241")) {
        String body =
            "{vectorSearch:{path:'v',queryVector:[1,0],stream:{"
                + budget
                + "}},count:{type:'total'}}";
        var search = QueryRequest.newBuilder().setIndexId(id).setQueryBson(bson(body)).build();
        var meta = metaRequest(body).toBuilder().setTargetIndexId(id).build();
        var error = assertThrows(StatusRuntimeException.class, () -> f.queries.search(search));
        assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        try {
          f.queries.searchMeta(meta);
          accepted.add(budget);
        } catch (StatusRuntimeException metaError) {
          assertThat(metaError.getStatus().getCode()).isEqualTo(error.getStatus().getCode());
        }
      }
      assertWithMessage("out-of-range budgets accepted by SearchMeta").that(accepted).isEmpty();
    }
  }

  @Test
  public void search_partitionedOpenEndedStreamWithTotalCount_countsBeyondFirstPage()
      throws Exception {
    assertOpenEndedTotal(2);
  }

  private void assertOpenEndedTotal(int partitions) throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, partitions);
      upsertStreamVectors(f, id, 512);
      var first =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(1)
                  .setQueryBson(
                      bson(
                          "{vectorSearch:{path:'v',queryVector:[1,0],stream:true},"
                              + "count:{type:'total'}}"))
                  .build());

      assertThat(first.getCursorId()).isNotEqualTo(0);
      var metadata = new RawBsonDocument(first.getMetadataBson().toByteArray());
      assertCompleteStream(f, false, first, 512, 97);
      assertThat(metadata.getDocument("count").getInt64("total").getValue()).isEqualTo(512);
    }
  }

  @Test
  public void search_filteredStream_countsAndDrainsMatchingLiveVectorsAcrossRefresh()
      throws Exception {
    assertFilteredStream(false, 1);
  }

  @Test
  public void search_partitionedFilteredStream_countsAndDrainsMatchingLiveVectorsAcrossRefresh()
      throws Exception {
    assertFilteredStream(false, 2);
  }

  @Test
  public void search_partitionedStreamWithWideInAndRange_countsAndPaginatesEligibleVectors()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, false, 2, true);
      var docs =
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE);
      var expected = new BitSet();
      for (int i = 0; i < 768; i++) {
        int label = i % 17;
        boolean hasVector = i % 5 != 0;
        docs.addDocumentsBson(
            bson(
                "{_id:%d,price:%d,tag:['tag-%d','shared']%s}"
                    .formatted(i, i, label, hasVector ? ",v:[" + (i + 1) + ",0]" : "")));
        if (hasVector && i >= 256 && label != 4) {
          expected.set(i);
        }
      }
      assertThat(f.docs.upsert(docs.build()).getIndexedCount()).isEqualTo(768);
      f.docs.delete(
          DeleteRequest.newBuilder()
              .setIndexId(id)
              .addIdsBson(bson("{_id:257}"))
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .build());
      expected.clear(257);
      var labels = new BsonArray();
      labels.add(new BsonString("shared"));
      for (int i = 0; i < 17; i++) {
        labels.add(new BsonString("tag-" + i));
      }
      String in = new BsonDocument("path", new BsonString("tag")).append("value", labels).toJson();
      String criteria =
          """
          {vectorSearch:{path:'v',queryVector:[1,0],stream:true,
           filter:{compound:{filter:[
             {in:%s},{range:{path:'price',gte:256}}
           ],mustNot:[{equals:{path:'tag',value:'tag-4'}}]}}},count:%s}
          """;
      String lowerBound = criteria.formatted(in, "{type:'lowerBound',threshold:1}");
      String total = criteria.formatted(in, "{type:'total'}");
      var meta = metaRequest(lowerBound).toBuilder().setTargetIndexId(id);
      long lower =
          metadata(f.queries.searchMeta(meta.build()))
              .getDocument("count")
              .getInt64("lowerBound")
              .getValue();
      assertThat(lower).isAtLeast(1L);
      assertThat(lower).isAtMost((long) expected.cardinality());
      assertThat(
              metadata(f.queries.searchMeta(meta.setQueryBson(bson(total)).build()))
                  .getDocument("count")
                  .getInt64("total")
                  .getValue())
          .isEqualTo(expected.cardinality());
      assertThat(f.hasOpenCursors(id)).isFalse();

      var request = QueryRequest.newBuilder().setIndexId(id).setBatchSize(1);
      var bounded = f.queries.search(request.setQueryBson(bson(lowerBound)).build());
      long reported =
          new RawBsonDocument(bounded.getMetadataBson().toByteArray())
              .getDocument("count")
              .getInt64("lowerBound")
              .getValue();
      assertThat(reported).isAtLeast(2L);
      assertThat(reported).isAtMost((long) expected.cardinality());
      assertThat(new RawBsonDocument(bounded.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
      assertThat(bounded.getCursorId()).isNotEqualTo(0);
      assertStreamMatches(f, false, bounded, expected, 17);
      assertThat(f.hasOpenCursors(id)).isFalse();

      var first = f.queries.search(request.setQueryBson(bson(total)).build());
      assertThat(totalCount(first)).isEqualTo(expected.cardinality());
      assertStreamMatches(f, false, first, expected, 17);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void vectorSearch_partitionedFilteredStream_drainsMatchingLiveVectorsAcrossRefresh()
      throws Exception {
    assertFilteredStream(true, 2);
  }

  private static long totalCount(QueryResponse response) {
    return new RawBsonDocument(response.getMetadataBson().toByteArray())
        .getDocument("count")
        .getInt64("total")
        .getValue();
  }

  private void assertFilteredStream(boolean vectorStage, int partitions) throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      int size = 384;
      String id = createStreamIndex(f, vectorStage, partitions, true);
      var docs =
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE);
      var expected = new BitSet(size);
      var disjunction = new BitSet(size);
      for (int i = 0; i < size; i++) {
        boolean hasVector = i % 5 != 0;
        boolean hasPrice = i % 7 != 0;
        boolean hasTag = i % 11 != 0;
        boolean blue = i % 2 == 0;
        int price = i % 13;
        docs.addDocumentsBson(
            bson(
                "{_id:"
                    + i
                    + (hasVector ? ",v:[" + (i + 1) + ",0]" : "")
                    + (hasPrice ? ",price:" + price : "")
                    + (hasTag ? ",tag:'" + (blue ? "blue" : "red") + "'" : "")
                    + "}"));
        if (hasVector && hasPrice && hasTag && blue && price >= 3 && price <= 8) {
          expected.set(i);
        }
        if (hasVector
            && hasPrice
            && price >= 4
            && price != 7
            && ((hasTag && !blue) || price == 6)) {
          disjunction.set(i);
        }
      }
      assertThat(f.docs.upsert(docs.build()).getIndexedCount()).isEqualTo(size);
      f.docs.delete(
          DeleteRequest.newBuilder()
              .setIndexId(id)
              .addIdsBson(bson("{_id:4}"))
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .build());
      expected.clear(4);
      String filter =
          vectorStage
              ? "{tag:'%s',price:{$gte:3,$lte:8}}"
              : "{compound:{filter:[{equals:{path:'tag',value:'%s'}},"
                  + "{range:{path:'price',gte:3,lte:8}}]}}";
      String criteria = "{path:'v',queryVector:[1,0],stream:true,filter:" + filter + "}";
      String body = vectorStage ? criteria : "{vectorSearch:" + criteria + ",count:{type:'total'}}";
      var request = QueryRequest.newBuilder().setIndexId(id).setBatchSize(1);
      String otherFilter =
          vectorStage
              ? "{$and:[{$or:[{tag:'red'},{price:6}]},{price:{$gte:4}},{price:{$ne:7}}]}"
              : "{compound:{should:[{equals:{path:'tag',value:'red'}},"
                  + "{equals:{path:'price',value:6}}],"
                  + "minimumShouldMatch:1,filter:[{range:{path:'price',gte:4}}],"
                  + "mustNot:[{equals:{path:'price',value:7}}]}}";
      String otherCriteria = "{path:'v',queryVector:[1,0],stream:true,filter:" + otherFilter + "}";
      var otherRequest =
          request
              .setQueryBson(
                  bson(
                      vectorStage
                          ? otherCriteria
                          : "{vectorSearch:" + otherCriteria + ",count:{type:'total'}}"))
              .build();
      var other =
          vectorStage ? f.queries.vectorSearch(otherRequest) : f.queries.search(otherRequest);
      if (!vectorStage) {
        assertThat(totalCount(other)).isEqualTo(disjunction.cardinality());
      }
      assertStreamMatches(f, vectorStage, other, disjunction, 5);
      var absent = request.setQueryBson(bson(body.formatted("green"))).build();
      var empty = vectorStage ? f.queries.vectorSearch(absent) : f.queries.search(absent);
      assertStreamMatches(f, vectorStage, empty, new BitSet(), 1);
      if (!vectorStage) {
        assertThat(totalCount(empty)).isEqualTo(0);
        var meta = metaRequest(body.formatted("blue")).toBuilder().setTargetIndexId(id);
        assertThat(
                metadata(f.queries.searchMeta(meta.build()))
                    .getDocument("count")
                    .getInt64("total")
                    .getValue())
            .isEqualTo(expected.cardinality());
        String lowerBound =
            "{vectorSearch:"
                + criteria.formatted("blue")
                + ",count:{type:'lowerBound',threshold:%d}}";
        for (int threshold : List.of(1, size)) {
          var count =
              metadata(
                      f.queries.searchMeta(
                          meta.setQueryBson(bson(lowerBound.formatted(threshold))).build()))
                  .getDocument("count")
                  .getInt64("lowerBound")
                  .getValue();
          assertThat(count).isAtLeast((long) Math.min(threshold, expected.cardinality()));
          assertThat(count).isAtMost((long) expected.cardinality());
        }
      }

      var matching = request.setQueryBson(bson(body.formatted("blue"))).build();
      var first = vectorStage ? f.queries.vectorSearch(matching) : f.queries.search(matching);
      assertThat(first.getCursorId()).isNotEqualTo(0);
      if (!vectorStage) {
        assertThat(totalCount(first)).isEqualTo(expected.cardinality());
      }
      f.upsert(id, "{_id:16,v:[17,0],price:3,tag:'red'}");
      f.upsert(id, "{_id:17,v:[18,0],price:3,tag:'blue'}");
      f.upsert(id, "{_id:1000,v:[1001,0],price:8,tag:'blue'}");
      assertStreamMatches(f, vectorStage, first, expected, 7);
      expected.clear(16);
      expected.set(17);
      expected.set(1000);
      var fresh = vectorStage ? f.queries.vectorSearch(matching) : f.queries.search(matching);
      if (!vectorStage) {
        assertThat(totalCount(fresh)).isEqualTo(expected.cardinality());
      }
      assertStreamMatches(f, vectorStage, fresh, expected, 13);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void getMore_vectorSearchAfterOpeningRpcDeadline_drainsWithFreshDeadline()
      throws Exception {
    assertResumeAfterDeadline(true, 1);
  }

  @Test
  public void getMore_partitionedVectorSearchAfterOpeningRpcDeadline_drainsWithFreshDeadline()
      throws Exception {
    assertResumeAfterDeadline(true, 2);
  }

  @Test
  public void getMore_partitionedSearchOperatorAfterOpeningRpcDeadline_drainsWithFreshDeadline()
      throws Exception {
    assertResumeAfterDeadline(false, 2);
  }

  private void assertResumeAfterDeadline(boolean vectorStage, int partitions) throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id = createStreamIndex(f, vectorStage, partitions);
      upsertStreamVectors(f, id, 512);
      var request = streamRequest(id, vectorStage, "{initialScoreBudget:4,lookaheadHits:2}");
      var deadline = io.grpc.Deadline.after(2, TimeUnit.SECONDS);
      var opener = f.queries.withDeadline(deadline);
      var first = vectorStage ? opener.vectorSearch(request) : opener.search(request);
      assertThat(first.getCursorId()).isNotEqualTo(0);
      // The first RPC has completed successfully. Only its deadline expires between pages.
      TimeUnit.NANOSECONDS.sleep(
          Math.max(0, deadline.timeRemaining(TimeUnit.NANOSECONDS))
              + TimeUnit.MILLISECONDS.toNanos(20));
      assertThat(deadline.isExpired()).isTrue();

      assertCompleteStream(f, vectorStage, first, 512, 53);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  private record SpillSettings(Path root, String previousPath, String previousCapacity)
      implements AutoCloseable {
    private static SpillSettings open(int queueEntries) {
      Path root = streamScratch.getRoot().toPath().resolve("vector-spill");
      return new SpillSettings(
          root,
          System.setProperty("mongot.vectorStream.scratchPath", root.toString()),
          System.setProperty("mongot.vectorStream.queueEntries", Integer.toString(queueEntries)));
    }

    private List<Path> runs() throws Exception {
      try (var files = Files.walk(this.root)) {
        return files.filter(file -> file.toString().endsWith(".bin")).toList();
      }
    }

    private void assertClean() throws Exception {
      try (var files = Files.list(this.root)) {
        assertThat(files.map(file -> file.getFileName().toString()).toList())
            .containsExactly("owner.lock");
      }
    }

    @Override
    public void close() {
      restoreSystemProperty("mongot.vectorStream.scratchPath", this.previousPath);
      restoreSystemProperty("mongot.vectorStream.queueEntries", this.previousCapacity);
    }
  }

  private static GetMoreRequest streamPage(long cursor, int batchSize) {
    return GetMoreRequest.newBuilder().setCursorId(cursor).setBatchSize(batchSize).build();
  }

  private static void assertCompleteStream(
      Fixture f, boolean vectorStage, QueryResponse first, int count, int batchSize) {
    var expected = new BitSet(count);
    expected.set(0, count);
    assertStreamMatches(f, vectorStage, first, expected, batchSize);
  }

  private static void assertStreamMatches(
      Fixture f, boolean vectorStage, QueryResponse first, BitSet expected, int batchSize) {
    var seen = new BitSet();
    String score = vectorStage ? "$vectorSearchScore" : "$searchScore";
    @Var var page = first;
    for (int i = 0; i <= expected.cardinality(); i++) {
      var batch = new RawBsonDocument(page.getBatchBson().toByteArray());
      for (var hit : batch.getArray("results")) {
        var doc = hit.asDocument();
        int id = doc.getNumber("_id").intValue();
        assertThat(id).isAtLeast(0);
        assertWithMessage("unexpected document %s", id).that(expected.get(id)).isTrue();
        assertWithMessage("duplicate document %s", id).that(seen.get(id)).isFalse();
        seen.set(id);
        float squaredDistance = (float) id * id;
        assertThat((float) doc.getNumber(score).doubleValue())
            .isEqualTo(1f / (1 + squaredDistance));
      }
      if (page.getCursorId() == 0) {
        break;
      }
      page =
          f.queries
              .withDeadlineAfter(5, TimeUnit.SECONDS)
              .getMore(streamPage(page.getCursorId(), batchSize));
    }
    assertThat(page.getCursorId()).isEqualTo(0);
    assertThat(seen).isEqualTo(expected);
  }

  @Test
  public void getMore_singleVectorPartitionBeyondLegacyCap_drainsEveryIdAndScoreOverRpc()
      throws Exception {
    Similarity.load();
    try (var spill = SpillSettings.open(512);
        var f = new Fixture(data())) {
      String id = createStreamIndex(f, true, 1);
      // The former cap applied per reader. Keep all vectors on a single partition.
      int count = 250_017;
      f.upsertMany(id, count, i -> "{_id:" + i + ",v:[" + (i + 1) + ",0]}");
      f.stats(id);
      var first = f.queries.vectorSearch(streamRequest(id, true, "true"));
      assertThat(spill.runs()).isNotEmpty();

      assertCompleteStream(f, true, first, count, 997);

      assertThat(f.hasOpenCursors(id)).isFalse();
      spill.assertClean();
    }
  }

  @Test
  public void getMore_damagedSpillInSearchOperator_retiresOnlyFailedCursor() throws Exception {
    assertDamagedSpillIsIsolated(false);
  }

  @Test
  public void getMore_damagedSpillInVectorStage_retiresOnlyFailedCursor() throws Exception {
    assertDamagedSpillIsIsolated(true);
  }

  private void assertDamagedSpillIsIsolated(boolean vectorStage) throws Exception {
    Similarity.load();
    try (var spill = SpillSettings.open(512);
        var f = new Fixture(data())) {
      String id = createStreamIndex(f, vectorStage, 2);
      int count = 6000;
      f.upsertMany(id, count, i -> "{_id:" + i + ",v:[" + (i + 1) + ",0]}");
      f.stats(id); // Refresh both partitions before pinning either snapshot.
      var request = streamRequest(id, vectorStage, "{initialScoreBudget:4096,lookaheadHits:2}");
      var damaged = vectorStage ? f.queries.vectorSearch(request) : f.queries.search(request);
      var damagedRuns = spill.runs();
      var coldRuns = new ArrayList<Path>();
      for (Path run : damagedRuns) {
        // The first 256 entries are already cached. Damage a run that needs another read.
        if (Files.size(run) > 256 * (Integer.BYTES + Float.BYTES) + Integer.BYTES) {
          coldRuns.add(run);
        }
      }
      assertThat(coldRuns).isNotEmpty();
      var survivor = vectorStage ? f.queries.vectorSearch(request) : f.queries.search(request);
      assertThat(spill.runs().size()).isGreaterThan(damagedRuns.size());
      for (Path run : coldRuns) {
        Files.write(run, new byte[0]);
      }

      var more = streamPage(damaged.getCursorId(), 31);
      var failure =
          assertThrows(
              StatusRuntimeException.class,
              () -> {
                for (int i = 0; i <= count; i++) {
                  var page = f.queries.getMore(more);
                  assertThat(page.getCursorId()).isEqualTo(damaged.getCursorId());
                }
              });
      assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
      assertThat(
              assertThrows(StatusRuntimeException.class, () -> f.queries.getMore(more))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
      assertThat(damagedRuns.stream().anyMatch(Files::exists)).isFalse();

      assertCompleteStream(f, vectorStage, survivor, count, 73);
      assertThat(f.hasOpenCursors(id)).isFalse();
      spill.assertClean();
    }
  }

  @Test
  public void vectorSearch_sharedMemoryPressureAcrossStages_rejectsThenReusesCapacity()
      throws Exception {
    Similarity.load();
    try (var spill = SpillSettings.open(16);
        var f = new Fixture(data())) {
      String search = createStreamIndex(f, false, 1);
      String vector = createStreamIndex(f, true, 2);
      upsertStreamVectors(f, search, 512);
      upsertStreamVectors(f, vector, 512);
      String options = "{initialScoreBudget:65536,lookaheadHits:2}";
      var request = streamRequest(search, false, options);
      var vectorRequest = streamRequest(vector, true, options);
      var held = new ArrayList<QueryResponse>();
      var pressure =
          assertThrows(
              StatusRuntimeException.class,
              () -> {
                for (int i = 0; i < 32; i++) {
                  var first = f.queries.search(request);
                  assertThat(first.getCursorId()).isNotEqualTo(0);
                  held.add(first);
                }
              });
      assertThat(pressure.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
      assertThat(held.size()).isGreaterThan(2);
      // Free one reader's reservation. The partitioned stage must unwind any partial open
      // when only one of its two readers can fit.
      f.queries.killCursor(
          KillCursorRequest.newBuilder().setCursorId(held.removeLast().getCursorId()).build());
      var rejected =
          assertThrows(StatusRuntimeException.class, () -> f.queries.vectorSearch(vectorRequest));
      assertThat(rejected.getStatus().getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
      assertThat(f.hasOpenCursors(vector)).isFalse();
      var retry = f.queries.search(request);
      assertCompleteStream(f, false, retry, 512, 97);
      var survivor = held.removeLast();
      for (var cursor : held) {
        f.queries.killCursor(
            KillCursorRequest.newBuilder().setCursorId(cursor.getCursorId()).build());
      }
      assertCompleteStream(f, false, survivor, 512, 39);
      assertCompleteStream(f, true, f.queries.vectorSearch(vectorRequest), 512, 63);
      assertThat(f.hasOpenCursors(search)).isFalse();
      assertThat(f.hasOpenCursors(vector)).isFalse();
      spill.assertClean();
    }
  }

  @Test
  public void expireIdle_activeDeepPageDoesNotBlockSweepOfIdleSiblings() throws Exception {
    Similarity.load();
    try (var spill = SpillSettings.open(16);
        var f = new Fixture(data());
        var workers = Executors.newFixedThreadPool(2)) {
      String id = createStreamIndex(f, false, 1);
      upsertStreamVectors(f, id, 512);
      var slow = new AtomicBoolean();
      var entered = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      slowStreamPages(f, id, slow, entered, release);
      var request = streamRequest(id, false, "{initialScoreBudget:128,lookaheadHits:2}");
      long first = f.queries.search(request).getCursorId();
      long second = f.queries.search(request).getCursorId();
      assertThat(spill.runs()).isNotEmpty();
      var field = StandaloneGrpcServer.class.getDeclaredField("queries");
      field.setAccessible(true);
      var service = (StandaloneQueryService) field.get(f.server);
      var leases = StandaloneQueryService.class.getDeclaredField("leases");
      leases.setAccessible(true);
      var registry = (Map<?, ?>) leases.get(service);
      assertThat(registry.keySet()).containsExactly(first, second);
      // Make the sweep encounter the active page before the idle sibling on every run.
      long active = (Long) registry.keySet().iterator().next();
      long idle = active == first ? second : first;
      slow.set(true);
      var page = workers.submit(() -> f.queries.getMore(streamPage(active, 400)));
      try {
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        // Advance only the inactivity clock, after the active page has acquired its lease.
        for (long cursor : List.of(active, idle)) {
          var lease = registry.get(cursor);
          var access = lease.getClass().getDeclaredField("lastAccess");
          access.setAccessible(true);
          access.setLong(lease, System.nanoTime() - Duration.ofMinutes(3).toNanos());
        }
        workers.submit(service::expireIdle).get(3, TimeUnit.SECONDS);
        assertThat(f.runtime.cursors().isDirectCursor(active)).isTrue();
        assertThat(f.runtime.cursors().isDirectCursor(idle)).isFalse();
      } finally {
        release.countDown();
      }
      assertThat(page.get(5, TimeUnit.SECONDS).getCursorId()).isEqualTo(active);
      f.queries.killCursor(KillCursorRequest.newBuilder().setCursorId(active).build());
      assertThat(f.hasOpenCursors(id)).isFalse();
      spill.assertClean();
    }
  }

  @Test
  public void killCursor_slowCancellationOfOnePage_doesNotBlockSignallingAnother()
      throws Exception {
    assertIndependentCancellation(CursorStop.KILL_RPC);
  }

  @Test
  public void generationRetired_slowCancellationOfOnePage_doesNotBlockSignallingAnother()
      throws Exception {
    assertIndependentCancellation(CursorStop.GENERATION_RETIRED);
  }

  @Test
  public void invalidateReads_slowCancellationOfOnePage_doesNotBlockSignallingAnother()
      throws Exception {
    assertIndependentCancellation(CursorStop.READ_LEASE_INVALIDATED);
  }

  private void assertIndependentCancellation(CursorStop stop) throws Exception {
    Similarity.load();
    try (var spill = SpillSettings.open(16);
        var f = new Fixture(data());
        var workers = Executors.newFixedThreadPool(4)) {
      String id = createStreamIndex(f, false, 1);
      upsertStreamVectors(f, id, 512);
      var firstCancellation = new AtomicBoolean(true);
      var paging = new AtomicBoolean();
      var bothActive = new CountDownLatch(2);
      var firstStopping = new CountDownLatch(1);
      var secondStopping = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      captureSnapshot(
          f,
          id,
          (actual, observed) -> {
            var entered = new AtomicBoolean();
            Mockito.doAnswer(
                    call -> {
                      Runnable check = call.getArgument(0);
                      actual.setCancellationCheck(
                          () -> {
                            if (paging.get() && entered.compareAndSet(false, true)) {
                              bothActive.countDown();
                              try {
                                while (!release.await(20, TimeUnit.MILLISECONDS)) {
                                  check.run();
                                }
                              } catch (StatusRuntimeException stopped) {
                                if (firstCancellation.getAndSet(false)) {
                                  firstStopping.countDown();
                                  // Model a producer that has observed cancellation but is slow to
                                  // unwind.
                                  awaitRelease(release);
                                } else {
                                  secondStopping.countDown();
                                }
                                throw stopped;
                              } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(interrupted);
                              }
                            }
                            check.run();
                          });
                      return null;
                    })
                .when(observed)
                .setCancellationCheck(ArgumentMatchers.any());
          });
      var request = streamRequest(id, false, "{initialScoreBudget:128,lookaheadHits:2}");
      var firstResult = f.queries.search(request);
      long first = firstResult.getCursorId();
      long second = f.queries.search(request).getCursorId();
      assertThat(spill.runs()).isNotEmpty();
      paging.set(true);
      var firstPage = workers.submit(() -> f.queries.getMore(streamPage(first, 400)));
      var secondPage = workers.submit(() -> f.queries.getMore(streamPage(second, 400)));
      try {
        assertThat(bothActive.await(5, TimeUnit.SECONDS)).isTrue();
        var stops = new ArrayList<Future<?>>();
        stops.add(
            workers.submit(
                () -> {
                  switch (stop) {
                    case KILL_RPC ->
                        f.queries.killCursor(
                            KillCursorRequest.newBuilder().setCursorId(first).build());
                    case GENERATION_RETIRED ->
                        f.server.generationRetired(firstResult.getGenerationId());
                    case READ_LEASE_INVALIDATED -> f.runtime.reads().invalidate(id);
                    default -> throw new AssertionError(stop);
                  }
                }));
        assertWithMessage("first reader observed %s", stop)
            .that(firstStopping.await(5, TimeUnit.SECONDS))
            .isTrue();
        if (stop == CursorStop.KILL_RPC) {
          stops.add(
              workers.submit(
                  () ->
                      f.queries.killCursor(
                          KillCursorRequest.newBuilder().setCursorId(second).build())));
        }
        assertWithMessage("second reader must observe %s while the first is unwinding", stop)
            .that(secondStopping.await(3, TimeUnit.SECONDS))
            .isTrue();
        release.countDown();
        for (var stopping : stops) {
          stopping.get(5, TimeUnit.SECONDS);
        }
        for (var page : List.of(firstPage, secondPage)) {
          var e =
              assertThrows(
                  java.util.concurrent.ExecutionException.class,
                  () -> page.get(5, TimeUnit.SECONDS));
          assertThat(Status.fromThrowable(e.getCause()).getCode()).isEqualTo(stop.expectedStatus);
        }
      } finally {
        release.countDown();
      }
      assertThat(f.hasOpenCursors(id)).isFalse();
      spill.assertClean();
    }
  }

  private static void awaitRelease(CountDownLatch release) {
    try {
      assertThat(release.await(15, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new AssertionError(interrupted);
    }
  }

  @Test
  public void search_readLeaseInvalidatedDuringOpeningPage_stopsBeforeCursorPublication()
      throws Exception {
    Similarity.load();
    try (var f = new Fixture(data());
        var caller = Executors.newSingleThreadExecutor()) {
      String id = createStreamIndex(f, false, 1);
      upsertStreamVectors(f, id, 512);
      var entered = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      captureSnapshot(
          f,
          id,
          (actual, observed) ->
              Mockito.doAnswer(
                      call -> {
                        Runnable cancellation = call.getArgument(0);
                        actual.setCancellationCheck(
                            () -> {
                              entered.countDown();
                              try {
                                while (!release.await(10, TimeUnit.MILLISECONDS)) {
                                  cancellation.run();
                                }
                              } catch (InterruptedException interrupted) {
                                throw new AssertionError(interrupted);
                              }
                              cancellation.run();
                            });
                        return null;
                      })
                  .when(observed)
                  .setCancellationCheck(ArgumentMatchers.any()));
      var request = streamRequest(id, false, "{initialScoreBudget:128,lookaheadHits:2}");
      var opening = caller.submit(() -> f.queries.search(request));
      try {
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        f.runtime.reads().invalidate(id);
        var failure =
            assertThrows(
                java.util.concurrent.ExecutionException.class,
                () -> opening.get(2, TimeUnit.SECONDS));
        assertThat(Status.fromThrowable(failure.getCause()).getCode())
            .isEqualTo(Status.Code.UNAVAILABLE);
      } finally {
        release.countDown();
      }
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void killCursor_activeSpillingGetMore_standaloneStopsBeforePageCompletes()
      throws Exception {
    assertActiveStop(CursorStop.KILL_RPC);
  }

  @Test
  public void killCursor_activeSpillingGetMore_nativeManagerStopsBeforePageCompletes()
      throws Exception {
    assertActiveStop(CursorStop.NATIVE_KILL);
  }

  @Test
  public void getMore_cancelledRpcWhileSpilling_releasesCursorAndScratch() throws Exception {
    assertActiveStop(CursorStop.CANCEL_GET_MORE_RPC);
  }

  @Test
  public void killCursor_getMoreHoldsLastAdmissionSlot_stopsPageAndReleasesScratch()
      throws Exception {
    assertActiveStop(CursorStop.KILL_RPC, 1, 1);
  }

  @Test
  public void killCursor_allEightWorkersPagingWithAdmissionAvailable_stopsOnlyTarget()
      throws Exception {
    assertActiveStop(CursorStop.KILL_RPC, 9, 8);
  }

  @Test
  public void getMore_cancelOneOfEightActivePages_otherCursorsContinue() throws Exception {
    assertActiveStop(CursorStop.CANCEL_GET_MORE_RPC, 9, 8);
  }

  @Test
  public void getMore_cancelledRpcHoldingLastAdmissionSlot_releasesCursorAndScratch()
      throws Exception {
    assertActiveStop(CursorStop.CANCEL_GET_MORE_RPC, 1, 1);
  }

  @Test
  public void killIndexCursors_activeSpillingGetMore_stopsBeforePageCompletes() throws Exception {
    assertActiveStop(CursorStop.NATIVE_INDEX_KILL);
  }

  @Test
  public void getMore_generationRetiredWhileSpilling_reportsMissingCursor() throws Exception {
    assertActiveStop(CursorStop.GENERATION_RETIRED);
  }

  @Test
  public void getMore_readLeaseInvalidatedWhileSpilling_reportsMissingCursor() throws Exception {
    assertActiveStop(CursorStop.READ_LEASE_INVALIDATED);
  }

  private enum CursorStop {
    KILL_RPC(Status.Code.CANCELLED),
    NATIVE_KILL(Status.Code.NOT_FOUND),
    CANCEL_GET_MORE_RPC(Status.Code.CANCELLED),
    NATIVE_INDEX_KILL(Status.Code.NOT_FOUND),
    GENERATION_RETIRED(Status.Code.NOT_FOUND),
    READ_LEASE_INVALIDATED(Status.Code.NOT_FOUND);

    final Status.Code expectedStatus;

    CursorStop(Status.Code expectedStatus) {
      this.expectedStatus = expectedStatus;
    }
  }

  private void assertActiveStop(CursorStop stop) throws Exception {
    assertActiveStop(stop, StandaloneConfig.development(data(), 0), 1);
  }

  private void assertActiveStop(CursorStop stop, int maxInFlightRequests, int activePages)
      throws Exception {
    var base = StandaloneConfig.development(data(), 0);
    assertActiveStop(
        stop,
        new StandaloneConfig(
            base.dataPath(),
            base.address(),
            base.documentLimits(),
            maxInFlightRequests,
            base.maxInFlightBytes(),
            base.minFreeDiskBytes(),
            base.commitInterval(),
            base.refreshInterval(),
            base.maxRpcDuration(),
            base.tls(),
            base.principals()),
        activePages);
  }

  private void assertActiveStop(CursorStop stop, StandaloneConfig config, int activePages)
      throws Exception {
    Similarity.load();
    Path root = streamScratch.getRoot().toPath().resolve("vector-spill");
    String pathKey = "mongot.vectorStream.scratchPath";
    String capacityKey = "mongot.vectorStream.queueEntries";
    String previousPath = System.setProperty(pathKey, root.toString());
    String previousCapacity = System.setProperty(capacityKey, "16");
    try (var f = new Fixture(config);
        var clients = Executors.newFixedThreadPool(activePages + 1);
        var rpc = Context.current().withCancellation()) {
      String id =
          f.create(
              "kill-active",
              "{mappings:{dynamic:false,fields:{"
                  + "v:{type:'vector',numDimensions:2,similarity:'euclidean'}}}}");
      f.awaitRpcDelivery();
      upsertStreamVectors(f, id, 512);
      f.awaitRpcDelivery();
      var slow = new AtomicBoolean();
      var entered = new CountDownLatch(activePages);
      var release = new CountDownLatch(1);
      slowStreamPages(f, id, slow, entered, release);
      var search =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setBatchSize(1)
              .setQueryBson(
                  bson(
                      "{vectorSearch:{path:'v',queryVector:[1,0],"
                          + "stream:{initialScoreBudget:128,lookaheadHits:2,refillEvery:1}}}"))
              .build();
      var firstPage = f.queries.search(search);
      long cursorId = firstPage.getCursorId();
      f.awaitRpcDelivery();
      assertThat(cursorId).isNotEqualTo(0);
      try (var paths = Files.walk(root)) {
        assertThat(paths.anyMatch(path -> path.toString().endsWith(".bin"))).isTrue();
      }
      var more = GetMoreRequest.newBuilder().setCursorId(cursorId).setBatchSize(400).build();
      var peerCursors = new ArrayList<Long>();
      for (int i = 1; i < activePages; i++) {
        peerCursors.add(f.queries.search(search).getCursorId());
      }
      var peerPages = new ArrayList<Future<QueryResponse>>();
      slow.set(true);
      try {
        var page = clients.submit(() -> rpc.call(() -> f.queries.getMore(more)));
        for (long peer : peerCursors) {
          peerPages.add(
              clients.submit(() -> f.queries.getMore(more.toBuilder().setCursorId(peer).build())));
        }
        assertWithMessage("all %s getMore requests reached their pinned readers", activePages)
            .that(entered.await(5, TimeUnit.SECONDS))
            .isTrue();
        var killed =
            clients.submit(
                () -> {
                  switch (stop) {
                    case NATIVE_KILL -> f.runtime.cursors().killCursor(cursorId);
                    case NATIVE_INDEX_KILL ->
                        f.runtime
                            .cursors()
                            .killIndexCursors(
                                f.runtime
                                    .liveIndexes()
                                    .getIndexById(new org.bson.types.ObjectId(id))
                                    .orElseThrow()
                                    .getGenerationId());
                    case GENERATION_RETIRED ->
                        f.server.generationRetired(firstPage.getGenerationId());
                    case READ_LEASE_INVALIDATED -> f.runtime.reads().invalidate(id);
                    case KILL_RPC ->
                        f.queries.killCursor(
                            KillCursorRequest.newBuilder().setCursorId(cursorId).build());
                    case CANCEL_GET_MORE_RPC -> rpc.cancel(null);
                  }
                });

        try {
          killed.get(5, TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException timeout) {
          throw new AssertionError(
              stop
                  + " did not complete with "
                  + activePages
                  + " active getMore requests and "
                  + config.maxInFlightRequests()
                  + " admission slots",
              timeout);
        }
        var aborted =
            assertThrows(
                java.util.concurrent.ExecutionException.class, () -> page.get(5, TimeUnit.SECONDS));
        assertThat(aborted.getCause()).isInstanceOf(StatusRuntimeException.class);
        assertThat(((StatusRuntimeException) aborted.getCause()).getStatus().getCode())
            .isEqualTo(stop.expectedStatus);
      } finally {
        release.countDown();
      }
      for (int i = 0; i < peerCursors.size(); i++) {
        var next = peerPages.get(i).get(5, TimeUnit.SECONDS);
        assertThat(next.getCursorId()).isEqualTo(peerCursors.get(i));
        assertThat(hitIds(new RawBsonDocument(next.getBatchBson().toByteArray()))).isNotEmpty();
        f.queries.killCursor(
            KillCursorRequest.newBuilder().setCursorId(next.getCursorId()).build());
      }
      // Client-side RPC cancellation can be acknowledged before the server finishes unlinking.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (f.hasOpenCursors(id) && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      assertThat(f.hasOpenCursors(id)).isFalse();
      f.awaitRpcDelivery();
      assertThat(
              assertThrows(StatusRuntimeException.class, () -> f.queries.getMore(more))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
      try (var files = Files.list(root)) {
        assertThat(files.map(path -> path.getFileName().toString()).toList())
            .containsExactly("owner.lock");
      }
    } finally {
      restoreSystemProperty(pathKey, previousPath);
      restoreSystemProperty(capacityKey, previousCapacity);
    }
  }

  private static void slowStreamPages(
      Fixture f, String id, AtomicBoolean slow, CountDownLatch entered, CountDownLatch release)
      throws Exception {
    captureSnapshot(
        f,
        id,
        (actual, observed) -> {
          var firstCheck = new AtomicBoolean(true);
          Mockito.doAnswer(
                  call -> {
                    Runnable check = call.getArgument(0);
                    actual.setCancellationCheck(
                        () -> {
                          if (slow.get()) {
                            if (firstCheck.getAndSet(false)) {
                              entered.countDown();
                            }
                            // Yield to the real reader periodically so it can observe each
                            // cancellation path.
                            try {
                              release.await(50, TimeUnit.MILLISECONDS);
                            } catch (InterruptedException interrupted) {
                              Thread.currentThread().interrupt();
                            }
                          }
                          check.run();
                        });
                    return null;
                  })
              .when(observed)
              .setCancellationCheck(ArgumentMatchers.any());
        });
  }

  @Test
  public void getMore_spilledCursorAcrossUpdateAndDelete_preservesSnapshotScores()
      throws Exception {
    Similarity.load();
    Path root = streamScratch.getRoot().toPath().resolve("vector-spill");
    String pathKey = "mongot.vectorStream.scratchPath";
    String capacityKey = "mongot.vectorStream.queueEntries";
    String previousPath = System.setProperty(pathKey, root.toString());
    String previousCapacity = System.setProperty(capacityKey, "16");
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "spill-refresh",
              "{mappings:{dynamic:false,fields:{"
                  + "v:{type:'vector',numDimensions:2,similarity:'euclidean'}}}}");
      upsertStreamVectors(f, id, 512);
      @Var
      var page =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(1)
                  .setQueryBson(
                      bson("{vectorSearch:{path:'v',queryVector:[1,0],stream:{lookaheadHits:2}}}"))
                  .build());
      assertThat(page.getCursorId()).isNotEqualTo(0);
      try (var paths = Files.walk(root)) {
        assertThat(paths.anyMatch(path -> path.toString().endsWith(".bin"))).isTrue();
      }
      // Select two documents that definitely have not been returned in the first page.
      var prefix = hitIds(new RawBsonDocument(page.getBatchBson().toByteArray()));
      var pending = IntStream.range(0, 512).filter(n -> !prefix.contains(n)).limit(2).toArray();
      f.upsert(id, "{_id:" + pending[0] + ",v:[-1000,0]}");
      f.docs.delete(
          DeleteRequest.newBuilder()
              .setIndexId(id)
              .addIdsBson(bson("{_id:" + pending[1] + "}"))
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .build());
      f.upsert(id, "{_id:512,v:[1,0]}");

      var seen = new ArrayList<Integer>();
      var nextSizes = List.of(1, 31, 2, 97);
      for (int poll = 0; poll < 513; poll++) {
        var batch = new RawBsonDocument(page.getBatchBson().toByteArray());
        for (var hit : batch.getArray("results")) {
          var doc = hit.asDocument();
          int original = doc.getNumber("_id").intValue();
          seen.add(original);
          float expected = 1f / (1 + original * original);
          assertThat((float) doc.getNumber("$searchScore").doubleValue()).isEqualTo(expected);
        }
        if (page.getCursorId() == 0) {
          break;
        }
        page =
            f.queries.getMore(
                GetMoreRequest.newBuilder()
                    .setCursorId(page.getCursorId())
                    .setBatchSize(nextSizes.get(poll % nextSizes.size()))
                    .build());
      }
      assertThat(page.getCursorId()).isEqualTo(0);
      assertThat(seen).containsExactlyElementsIn(IntStream.range(0, 512).boxed().toList());
      assertThat(f.hasOpenCursors(id)).isFalse();
      try (var files = Files.list(root)) {
        assertThat(files.map(path -> path.getFileName().toString()).toList())
            .containsExactly("owner.lock");
      }
    } finally {
      restoreSystemProperty(pathKey, previousPath);
      restoreSystemProperty(capacityKey, previousCapacity);
    }
  }

  @Test
  public void getMore_deepByteLimitedResponse_deliversTheBufferedSuffix() throws Exception {
    Similarity.load();
    try (var f = new Fixture(queryConfigWithLimit(148))) {
      var id =
          f.create(
              "deep-paged",
              "{mappings:{dynamic:false,fields:{v:{type:'vector',"
                  + "numDimensions:2,similarity:'euclidean'}}}}");
      f.upsert(id, "{_id:1,v:[1,0]}");
      f.upsert(id, "{_id:2,v:[2,0]}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(bson("{vectorSearch:{path:'v',queryVector:[1,0],stream:true}}"))
              .build();

      var first = f.queries.search(request);
      assertThat(first.getCursorId()).isNotEqualTo(0);
      var second =
          f.queries.getMore(
              GetMoreRequest.newBuilder().setCursorId(first.getCursorId()).setBatchSize(1).build());

      assertThat(first.getSerializedSize()).isAtMost(148);
      assertThat(second.getSerializedSize()).isAtMost(148);
      assertThat(hitIds(new RawBsonDocument(first.getBatchBson().toByteArray())))
          .containsExactly(1);
      assertThat(hitIds(new RawBsonDocument(second.getBatchBson().toByteArray())))
          .containsExactly(2);
      assertThat(second.getCursorId()).isEqualTo(0);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void getMore_deepStreamDuringRefresh_readsPinnedSnapshot() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "deep-snapshot",
              "{mappings:{dynamic:false,fields:{v:{type:'vector',"
                  + "numDimensions:2,similarity:'euclidean'}}}}");
      f.upsert(id, "{_id:1,v:[1,0]}");
      f.upsert(id, "{_id:2,v:[2,0]}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setBatchSize(1)
              .setQueryBson(
                  bson(
                      "{vectorSearch:{path:'v',queryVector:[1,0],"
                          + "stream:{initialScoreBudget:1,lookaheadHits:1}}}"))
              .build();
      var first = f.queries.search(request);
      assertThat(hitIds(new RawBsonDocument(first.getBatchBson().toByteArray())))
          .containsExactly(1);
      f.upsert(id, "{_id:2,v:[8,0]}");
      f.upsert(id, "{_id:3,v:[1,0]}");

      var second =
          f.queries.getMore(
              GetMoreRequest.newBuilder().setCursorId(first.getCursorId()).setBatchSize(8).build());

      var batch = new RawBsonDocument(second.getBatchBson().toByteArray());
      assertThat(hitIds(batch)).containsExactly(2);
      assertThat(
              batch
                  .getArray("results")
                  .getFirst()
                  .asDocument()
                  .getNumber("$searchScore")
                  .doubleValue())
          .isEqualTo(0.5);
      assertThat(second.getCursorId()).isEqualTo(0);
      assertThat(f.hasOpenCursors(id)).isFalse();
    }
  }

  @Test
  public void getMore_deepStreamAtExplicitCap_retiresCursor() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var id =
          f.create(
              "deep-cap",
              "{mappings:{dynamic:false,fields:{v:{type:'vector',"
                  + "numDimensions:2,similarity:'euclidean'}}}}");
      f.upsert(id, "{_id:1,v:[1,0]}");
      f.upsert(id, "{_id:2,v:[2,0]}");
      var first =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(1)
                  .setQueryBson(
                      bson(
                          "{vectorSearch:{path:'v',queryVector:[1,0],"
                              + "stream:{initialScoreBudget:1,lookaheadHits:1,maxCachedNodes:1}}}"))
                  .build());
      var more =
          GetMoreRequest.newBuilder().setCursorId(first.getCursorId()).setBatchSize(1).build();

      var error = assertThrows(StatusRuntimeException.class, () -> f.queries.getMore(more));

      assertThat(first.getCursorId()).isNotEqualTo(0L);
      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(error).hasMessageThat().contains("maxCachedNodes=1");
      assertThat(f.hasOpenCursors(id)).isFalse();
      assertThat(
              assertThrows(StatusRuntimeException.class, () -> f.queries.getMore(more))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
    }
  }

  @Test
  public void vectorSearch_scalarFullPool_ordersTiedCandidatesByRetainedFloats() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("scalar-full")
                      .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                      .setDefinitionBson(
                          bson(
                              "{fields:[{type:'vector',path:'v',numDimensions:4,"
                                  + "similarity:'euclidean',quantization:'scalar'}]}"))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      // The anchors set the scalar range. The first two vectors fall in the same bin.
      f.docs.upsert(
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .addDocumentsBson(bson("{_id:'first',v:[0.1,0.1,0.1,0.1]}"))
              .addDocumentsBson(bson("{_id:'target',v:[0.01,0.01,0.01,0.01]}"))
              .addDocumentsBson(bson("{_id:'low',v:[-100,-100,-100,-100]}"))
              .addDocumentsBson(bson("{_id:'high',v:[100,100,100,100]}"))
              .build());

      var request = QueryRequest.newBuilder().setIndexId(id);
      String fields = "{path:'v',queryVector:[0.01,0.01,0.01,0.01],limit:1,numCandidates:4,stream:";
      var normal = f.queries.vectorSearch(request.setQueryBson(bson(fields + "{}}")).build());
      var full =
          f.queries.vectorSearch(request.setQueryBson(bson(fields + "{rescoreAll:true}}")).build());

      var before = new RawBsonDocument(normal.getBatchBson().toByteArray()).getArray("results");
      var after = new RawBsonDocument(full.getBatchBson().toByteArray()).getArray("results");
      assertThat(before.get(0).asDocument().getString("_id").getValue()).isEqualTo("first");
      assertThat(after).hasSize(1);
      assertThat(after.get(0).asDocument().getString("_id").getValue()).isEqualTo("target");
    }
  }

  @Test
  public void vectorSearch_streamingBinaryFullPool_returnsExactNeighbor() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("full-pool")
                      .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                      .setDefinitionBson(
                          bson(
                              "{fields:[{type:'vector',path:'v',numDimensions:8,"
                                  + "similarity:'euclidean',quantization:'binary'}]}"))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      String target = "[30,20,10,0,0,0,0,0]";
      String distractor = "[10,20,30,0,0,0,0,0]";
      String negative = "[-10,-20,-30,0,0,0,0,0]";
      var docs =
          UpsertRequest.newBuilder()
              .setIndexId(id)
              .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
              .addDocumentsBson(bson("{_id:'a',v:" + distractor + "}"))
              .addDocumentsBson(bson("{_id:'b',v:" + distractor + "}"))
              .addDocumentsBson(bson("{_id:'c',v:" + distractor + "}"))
              .addDocumentsBson(bson("{_id:'target',v:" + target + "}"))
              .addDocumentsBson(bson("{_id:'d',v:" + negative + "}"))
              .addDocumentsBson(bson("{_id:'e',v:" + negative + "}"))
              .addDocumentsBson(bson("{_id:'f',v:" + negative + "}"))
              .addDocumentsBson(bson("{_id:'g',v:[-30,-20,-10,0,0,0,0,0]}"));
      f.docs.upsert(docs.build());

      String fields = "{path:'v',queryVector:" + target + ",limit:1,numCandidates:8,stream:";
      var request = QueryRequest.newBuilder().setIndexId(id);
      var standard = f.queries.vectorSearch(request.setQueryBson(bson(fields + "{}}")).build());
      var full =
          f.queries.vectorSearch(request.setQueryBson(bson(fields + "{rescoreAll:true}}")).build());

      var first = new RawBsonDocument(standard.getBatchBson().toByteArray()).getArray("results");
      var hits = new RawBsonDocument(full.getBatchBson().toByteArray()).getArray("results");
      assertThat(first.get(0).asDocument().getString("_id").getValue()).isNotEqualTo("target");
      assertThat(hits).hasSize(1);
      assertThat(hits.get(0).asDocument().getString("_id").getValue()).isEqualTo("target");
    }
  }

  @Test
  public void search_streamingVectorOperator_executesWithDefaultsAndExplain() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "default",
              "{mappings:{dynamic:false,fields:{embedding:"
                  + "{type:'vector',numDimensions:3,similarity:'cosine'}}}}");
      f.upsert(id, "{_id:'near',embedding:[1.0,0.0,0.0]}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(
                  bson(
                      "{vectorSearch:{path:'embedding',queryVector:[1.0,0.0,0.0],"
                          + "limit:1,numCandidates:2,stream:true}}"))
              .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS);
      var response = f.queries.search(request.build());

      assertThat(new RawBsonDocument(response.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
      var detail =
          new RawBsonDocument(response.getExplainBson().toByteArray()).getDocument("streamStats");
      assertThat(detail.getArray("segments")).hasSize(1);
      var qp =
          f.queries.search(
              request
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_QUERY_PLANNER)
                  .build());
      var plan = new RawBsonDocument(qp.getExplainBson().toByteArray()).getDocument("streamStats");
      assertThat(plan.getString("initialScoreBudgetSource").getValue()).isEqualTo("derived");
      assertThat(plan.containsKey("segments")).isFalse();
      assertThat(plan.containsKey("prefetchWorkLimit")).isFalse();

      var open =
          f.queries.search(
              request
                  .setQueryBson(
                      bson(
                          "{vectorSearch:{path:'embedding',queryVector:[1.0,0.0,0.0],"
                              + "numCandidates:2,stream:{lookaheadHits:17}}}"))
                  .build());
      var openPlan =
          new RawBsonDocument(open.getExplainBson().toByteArray()).getDocument("streamStats");
      assertThat(openPlan.getBoolean("openEnded").getValue()).isTrue();
      assertThat(openPlan.getBoolean("deep").getValue()).isTrue();
      assertThat(openPlan.getInt32("lookaheadHits").getValue()).isEqualTo(17);
      assertThat(openPlan.getInt32("maxCachedNodes").getValue()).isEqualTo(Integer.MAX_VALUE);
      assertThat(openPlan.containsKey("prefetchWorkLimit")).isFalse();
    }
  }

  @Test
  public void vectorSearch_explain_returnsPlanAndTracesPagedExecution() throws Exception {
    com.xgen.mongot.index.lucene.vector.Similarity.load();
    try (var f = new Fixture(data())) {
      String id =
          f.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("explain-vectors")
                      .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                      .setDefinitionBson(
                          bson(
                              "{fields:[{type:'vector',path:'embedding',"
                                  + "numDimensions:3,similarity:'cosine'}]}"))
                      .build())
              .getIndexId();
      f.ready(id, 1);
      f.upsert(id, "{_id:'a',embedding:[1.0,0.0,0.0]}");
      f.upsert(id, "{_id:'b',embedding:[0.9,0.1,0.0]}");
      var request =
          QueryRequest.newBuilder()
              .setIndexId(id)
              .setQueryBson(bson("{path:'embedding',queryVector:[1.0,0.0,0.0],exact:true,limit:2}"))
              .setBatchSize(1);

      var plan =
          f.queries.vectorSearch(
              request
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_QUERY_PLANNER)
                  .build());
      var first =
          f.queries.vectorSearch(
              request
                  .setExplainVerbosity(ExplainVerbosity.EXPLAIN_VERBOSITY_EXECUTION_STATS)
                  .build());
      var next =
          f.queries.getMore(
              GetMoreRequest.newBuilder()
                  .setCursorId(first.getCursorId())
                  .setBatchSize(100)
                  .build());

      assertThat(new RawBsonDocument(plan.getExplainBson().toByteArray()).containsKey("query"))
          .isTrue();
      assertThat(new RawBsonDocument(plan.getBatchBson().toByteArray()).getArray("results"))
          .isEmpty();
      assertThat(plan.getCursorId()).isEqualTo(0);
      assertThat(first.getCursorId()).isNotEqualTo(0);
      assertThat(new RawBsonDocument(first.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
      assertThat(new RawBsonDocument(next.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
      assertThat(
              new RawBsonDocument(next.getExplainBson().toByteArray())
                  .getDocument("resourceUsage")
                  .getNumber("numBatches")
                  .intValue())
          .isEqualTo(2);
      assertThat(next.getCursorId()).isEqualTo(0);
    }
  }

  @Test
  public void vectorPush_usesExistingVectorSchemaAndReader() throws Exception {
    Similarity.load();
    try (var f = new Fixture(data())) {
      var index =
          f.catalog.createIndex(
              CreateIndexRequest.newBuilder()
                  .setName("vectors")
                  .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                  .setDefinitionBson(
                      bson(
                          "{fields:[{type:'vector',path:'embedding',"
                              + "numDimensions:3,similarity:'cosine'}]}"))
                  .build());
      String id = index.getIndexId();
      f.ready(id, 1);
      f.upsert(id, "{_id:'near',embedding:[1.0,0.0,0.0]}");
      var result =
          f.queries.vectorSearch(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setQueryBson(
                      bson("{path:'embedding',queryVector:[1.0,0.0,0.0],exact:true,limit:1}"))
                  .build());
      assertThat(new RawBsonDocument(result.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
    }
  }

  @Test
  public void ownershipLock_rejectsSecondRuntime() throws Exception {
    Path data = data();
    try (var f = new Fixture(data)) {
      assertThrows(
          IOException.class, () -> new StandaloneRuntime(StandaloneConfig.development(data, 0)));
    }
  }

  @Test
  public void getMore_compatiblePublicationDuringReadinessCheck_preservesCursor() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("readiness-race", "{mappings:{fields:{title:{type:'string'}}}}");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");
      var cursor =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(1)
                  .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
                  .build());
      assertThat(cursor.getCursorId()).isNotEqualTo(0);
      var live = f.runtime.liveIndexes();
      var interleaved = Mockito.mock(IndexCatalog.class, AdditionalAnswers.delegatesTo(live));
      var publish = new AtomicBoolean(true);
      Mockito.doAnswer(
              call -> {
                var captured = live.getIndexById(call.getArgument(0));
                if (publish.compareAndSet(true, false)) {
                  f.runtime.updateIndex(
                      UpdateIndexRequest.newBuilder()
                          .setIndexId(id)
                          .setExpectedRevision(1)
                          .setDefinitionBson(
                              bson(
                                  "{mappings:{fields:{title:{type:'string'},tag:{type:'token'}}}}"))
                          .build());
                  assertThat(f.runtime.describeIndex(id).getGenerationId())
                      .isEqualTo(cursor.getGenerationId());
                  assertThat(f.runtime.describeIndex(id).getActiveRevision()).isEqualTo(2);
                }
                return captured;
              })
          .when(interleaved)
          .getIndexById(ArgumentMatchers.any());
      var field = f.runtime.reads().getClass().getDeclaredField("live");
      field.setAccessible(true);
      field.set(f.runtime.reads(), interleaved);

      var more =
          f.queries.getMore(GetMoreRequest.newBuilder().setCursorId(cursor.getCursorId()).build());

      assertThat(new RawBsonDocument(more.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
    }
  }

  @Test
  public void search_serialSinglePartition_cachesOrdinaryQueriesOnly() throws Exception {
    assertQueryCaching(1, false);
  }

  @Test
  public void search_concurrentSinglePartition_cachesOrdinaryQueriesOnly() throws Exception {
    assertQueryCaching(1, true);
  }

  @Test
  public void search_serialMultiplePartitions_cachesOrdinaryQueriesOnly() throws Exception {
    assertQueryCaching(2, false);
  }

  @Test
  public void search_concurrentMultiplePartitions_cachesOrdinaryQueriesOnly() throws Exception {
    assertQueryCaching(2, true);
  }

  private void assertQueryCaching(int partitions, boolean concurrent) throws Exception {
    try (var f = new Fixture(data())) {
      String id =
          f.create(
              "query-cache",
              "{numPartitions:"
                  + partitions
                  + ",mappings:{fields:{title:{type:'string'},key:{type:'token'}}}}");
      f.upsert(id, "{_id:'a',title:'coffee',key:'a'}");
      var captured = captureSnapshot(f, id);
      var plain = bson("{text:{path:'title',query:'coffee'},concurrent:" + concurrent + "}");
      var join =
          bson(
              "{compound:{filter:[{join:{localField:'key',foreignField:'key',"
                  + "operator:{exists:{path:'title'}}}}]},concurrent:"
                  + concurrent
                  + "}");

      f.queries.search(QueryRequest.newBuilder().setIndexId(id).setQueryBson(plain).build());
      var caches =
          snapshotSearchers(captured.get().actual(), partitions).stream()
              .map(IndexSearcher::getQueryCache)
              .toList();
      assertThat(caches).hasSize(partitions);
      assertThat(caches).doesNotContain(null);

      f.queries.search(QueryRequest.newBuilder().setIndexId(id).setQueryBson(join).build());
      assertThat(
              snapshotSearchers(captured.get().actual(), partitions).stream()
                  .map(IndexSearcher::getQueryCache)
                  .toList())
          .containsExactlyElementsIn(Collections.nCopies(partitions, null));

      f.queries.searchMeta(
          SearchMetaRequest.newBuilder().setTargetIndexId(id).setQueryBson(plain).build());
      assertThat(
              snapshotSearchers(captured.get().actual(), partitions).stream()
                  .map(IndexSearcher::getQueryCache)
                  .toList())
          .containsExactlyElementsIn(caches)
          .inOrder();

      f.queries.searchMeta(
          SearchMetaRequest.newBuilder().setTargetIndexId(id).setQueryBson(join).build());
      assertThat(
              snapshotSearchers(captured.get().actual(), partitions).stream()
                  .map(IndexSearcher::getQueryCache)
                  .toList())
          .containsExactlyElementsIn(Collections.nCopies(partitions, null));
    }
  }

  private static List<IndexSearcher> snapshotSearchers(QuerySnapshot snapshot, int partitions)
      throws Exception {
    var wrapped = snapshot.getClass().getDeclaredField("snapshot");
    wrapped.setAccessible(true);
    var pinned = wrapped.get(snapshot);
    List<?> snapshots;
    if (partitions == 1) {
      snapshots = List.of(pinned);
    } else {
      var children = pinned.getClass().getDeclaredField("snapshots");
      children.setAccessible(true);
      snapshots = (List<?>) children.get(pinned);
    }
    var searchers = new ArrayList<IndexSearcher>();
    for (var child : snapshots) {
      var referenceField = child.getClass().getDeclaredField("reference");
      referenceField.setAccessible(true);
      var reference = referenceField.get(child);
      var getSearcher = reference.getClass().getDeclaredMethod("getIndexSearcher");
      getSearcher.setAccessible(true);
      searchers.add((IndexSearcher) getSearcher.invoke(reference));
    }
    return searchers;
  }

  @Test
  public void search_deadlineBeforeLuceneWork_abortsScan() throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("cancel-probe");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      var finished = new CountDownLatch(1);
      var completedUnderCancelledContext = new AtomicBoolean();
      captureSnapshot(
          f,
          id,
          (actual, observed) -> {
            Mockito.doAnswer(
                    call -> {
                      var context = Context.current();
                      var cancelled = new CountDownLatch(1);
                      context.addListener(unused -> cancelled.countDown(), Runnable::run);
                      try {
                        assertThat(cancelled.await(5, TimeUnit.SECONDS)).isTrue();
                        var result =
                            actual.query(
                                call.getArgument(0),
                                call.getArgument(1),
                                call.getArgument(2),
                                call.getArgument(3));
                        completedUnderCancelledContext.set(context.isCancelled());
                        return result;
                      } finally {
                        finished.countDown();
                      }
                    })
                .when(observed)
                .query(
                    ArgumentMatchers.any(),
                    ArgumentMatchers.any(),
                    ArgumentMatchers.any(),
                    ArgumentMatchers.any());
          });

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  f.queries
                      .withDeadlineAfter(1, TimeUnit.SECONDS)
                      .search(
                          QueryRequest.newBuilder()
                              .setIndexId(id)
                              .setQueryBson(
                                  bson("{text:{path:'title',query:'coffee'},count:{type:'total'}}"))
                              .build()));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
      assertThat(finished.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(completedUnderCancelledContext.get()).isFalse();
    }
  }

  @Test
  public void getMore_completedSearchAndExpiredGetMore_useCurrentRpcCancellation()
      throws Exception {
    try (var f = new Fixture(data())) {
      String id = f.create("get-more-cancellation");
      f.upsert(id, "{_id:'a',title:'coffee'}");
      f.upsert(id, "{_id:'b',title:'coffee'}");
      f.upsert(id, "{_id:'c',title:'coffee'}");
      var searchFinished = new CountDownLatch(1);
      var scanFinished = new CountDownLatch(1);
      var expire = new AtomicBoolean();
      var scannedAfterCancellation = new AtomicBoolean();
      captureSnapshot(
          f,
          id,
          (actual, observed) -> {
            Mockito.doAnswer(
                    call -> {
                      Context.current()
                          .addListener(unused -> searchFinished.countDown(), Runnable::run);
                      var result =
                          actual.query(
                              call.getArgument(0),
                              call.getArgument(1),
                              call.getArgument(2),
                              call.getArgument(3));
                      var producer =
                          Mockito.mock(
                              BatchProducer.class,
                              AdditionalAnswers.delegatesTo(result.searchBatchProducer));
                      var searcher = snapshotSearchers(actual, 1).getFirst();
                      Mockito.doAnswer(
                              batch -> {
                                if (!expire.get()) {
                                  // Exercise the actual Lucene callback even when this small
                                  // fixture has buffered hits.
                                  searcher.getTimeout().shouldExit();
                                  result.searchBatchProducer.execute(
                                      batch.getArgument(0), batch.getArgument(1));
                                  return null;
                                }
                                var cancelled = new CountDownLatch(1);
                                Context.current()
                                    .addListener(unused -> cancelled.countDown(), Runnable::run);
                                try {
                                  assertThat(cancelled.await(5, TimeUnit.SECONDS)).isTrue();
                                  searcher.getTimeout().shouldExit();
                                  scannedAfterCancellation.set(true);
                                  result.searchBatchProducer.execute(
                                      batch.getArgument(0), batch.getArgument(1));
                                  return null;
                                } finally {
                                  scanFinished.countDown();
                                }
                              })
                          .when(producer)
                          .execute(ArgumentMatchers.any(), ArgumentMatchers.any());
                      return new SearchProducerAndMetaResults(producer, result.metaResults);
                    })
                .when(observed)
                .query(
                    ArgumentMatchers.any(),
                    ArgumentMatchers.any(),
                    ArgumentMatchers.any(),
                    ArgumentMatchers.any());
          });
      var first =
          f.queries.search(
              QueryRequest.newBuilder()
                  .setIndexId(id)
                  .setBatchSize(1)
                  .setQueryBson(bson("{text:{path:'title',query:'coffee'}}"))
                  .build());
      assertThat(searchFinished.await(5, TimeUnit.SECONDS)).isTrue();

      var request =
          GetMoreRequest.newBuilder().setCursorId(first.getCursorId()).setBatchSize(1).build();
      var second = f.queries.getMore(request);
      assertThat(new RawBsonDocument(second.getBatchBson().toByteArray()).getArray("results"))
          .hasSize(1);
      assertThat(second.getCursorId()).isEqualTo(first.getCursorId());
      expire.set(true);
      var error =
          assertThrows(
              StatusRuntimeException.class,
              () -> f.queries.withDeadlineAfter(1, TimeUnit.SECONDS).getMore(request));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
      assertThat(scanFinished.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(scannedAfterCancellation.get()).isFalse();
      assertThat(
              assertThrows(StatusRuntimeException.class, () -> f.queries.getMore(request))
                  .getStatus()
                  .getCode())
          .isEqualTo(Status.Code.NOT_FOUND);
    }
  }

  private interface SnapshotObserver {
    void accept(QuerySnapshot actual, QuerySnapshot observed) throws Exception;
  }

  private record CapturedSnapshot(QuerySnapshot actual, QuerySnapshot observed) {}

  private static AtomicReference<CapturedSnapshot> captureSnapshot(Fixture f, String id)
      throws Exception {
    return captureSnapshot(f, id, (actual, observed) -> {});
  }

  private static AtomicReference<CapturedSnapshot> captureSnapshot(
      Fixture f, String id, SnapshotObserver observer) throws Exception {
    var captured = new AtomicReference<CapturedSnapshot>();
    try (var lease = f.runtime.reads().acquire(id, "")) {
      var initialized = lease.index();
      var reader = (SearchIndexReader) lease.reader();
      var observedReader =
          Mockito.mock(SearchIndexReader.class, AdditionalAnswers.delegatesTo(reader));
      Mockito.doAnswer(
              call -> {
                var actual = reader.acquireQuerySnapshot(call.getArgument(0));
                var observed =
                    Mockito.mock(QuerySnapshot.class, AdditionalAnswers.delegatesTo(actual));
                observer.accept(actual, observed);
                captured.set(new CapturedSnapshot(actual, observed));
                return observed;
              })
          .when(observedReader)
          .acquireQuerySnapshot(ArgumentMatchers.anyBoolean());
      var readerField = initialized.getClass().getDeclaredField("reader");
      readerField.setAccessible(true);
      readerField.set(initialized, observedReader);
    }
    return captured;
  }

  private static void restoreSystemProperty(String name, String value) {
    if (value == null) {
      System.clearProperty(name);
    } else {
      System.setProperty(name, value);
    }
  }

  private Path data() {
    return this.folder.getRoot().toPath().resolve("data");
  }

  private static ByteString bson(String json) {
    return ByteString.copyFrom(StandaloneDefinitionValidator.encode(BsonDocument.parse(json)));
  }

  private static final class Fixture implements AutoCloseable {
    private final StandaloneRuntime runtime;
    private final StandaloneGrpcServer server;
    private final ManagedChannel channel;
    private final CatalogServiceGrpc.CatalogServiceBlockingStub catalog;
    private final DocumentServiceGrpc.DocumentServiceBlockingStub docs;
    private final QueryServiceGrpc.QueryServiceBlockingStub queries;

    private Fixture(Path data) throws Exception {
      this(StandaloneConfig.development(data, 0));
    }

    private Fixture(StandaloneConfig config) throws Exception {
      this(config, new io.grpc.Metadata());
    }

    private Fixture(StandaloneConfig config, io.grpc.Metadata headers) throws Exception {
      this(
          config,
          headers,
          FeatureFlags.communityDefaults(),
          DynamicFeatureFlagRegistry.communityDefault());
    }

    private Fixture(
        StandaloneConfig config,
        io.grpc.Metadata headers,
        FeatureFlags flags,
        DynamicFeatureFlagRegistry dynamicFlags)
        throws Exception {
      this.runtime = new StandaloneRuntime(config, flags, dynamicFlags);
      this.server = new StandaloneGrpcServer(this.runtime).start();
      // Method timeouts start afresh for every RPC; a deadline stored on a stub is absolute.
      this.channel =
          NettyChannelBuilder.forAddress("127.0.0.1", this.server.port())
              .usePlaintext()
              .defaultServiceConfig(
                  Map.of(
                      "methodConfig", List.of(Map.of("name", List.of(Map.of()), "timeout", "45s"))))
              .build();
      this.catalog =
          CatalogServiceGrpc.newBlockingStub(this.channel)
              .withInterceptors(io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(headers));
      this.docs =
          DocumentServiceGrpc.newBlockingStub(this.channel)
              .withInterceptors(io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(headers));
      this.queries =
          QueryServiceGrpc.newBlockingStub(this.channel)
              .withInterceptors(io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(headers));
    }

    private DefaultConfigManager stopReconciliation() throws Exception {
      var reconcilerField = StandaloneRuntime.class.getDeclaredField("reconciler");
      reconcilerField.setAccessible(true);
      var reconciler =
          (java.util.concurrent.ScheduledThreadPoolExecutor) reconcilerField.get(this.runtime);
      reconciler.shutdown();
      assertThat(reconciler.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
      var managerField = StandaloneRuntime.class.getDeclaredField("configManager");
      managerField.setAccessible(true);
      return (DefaultConfigManager) managerField.get(this.runtime);
    }

    private String create(String name) throws Exception {
      return create(name, "{mappings:{dynamic:true}}");
    }

    private String create(String name, String definition) throws Exception {
      String id =
          this.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName(name)
                      .setType(IndexType.INDEX_TYPE_SEARCH)
                      .setDefinitionBson(bson(definition))
                      .build())
              .getIndexId();
      ready(id, 1);
      return id;
    }

    private String createVector() throws Exception {
      String id =
          this.catalog
              .createIndex(
                  CreateIndexRequest.newBuilder()
                      .setName("vectors")
                      .setType(IndexType.INDEX_TYPE_VECTOR_SEARCH)
                      .setDefinitionBson(
                          bson(
                              "{fields:[{type:'vector',path:'v',numDimensions:3,"
                                  + "similarity:'cosine'}]}"))
                      .build())
              .getIndexId();
      ready(id, 1);
      return id;
    }

    private IndexDescription ready(String id, long revision) throws Exception {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline) {
        awaitRpcDelivery();
        var index = this.catalog.getIndex(GetIndexRequest.newBuilder().setIndexId(id).build());
        if (index.getLifecycleState().equals("READY") && index.getActiveRevision() == revision) {
          return index;
        }
        Thread.sleep(20);
      }
      throw new AssertionError(
          "Index never became ready: "
              + this.catalog.getIndex(GetIndexRequest.newBuilder().setIndexId(id).build()));
    }

    private void upsert(String id, String json) throws Exception {
      awaitRpcDelivery();
      assertThat(
              this.docs
                  .upsert(
                      UpsertRequest.newBuilder()
                          .setWriteConcern(DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE)
                          .setIndexId(id)
                          .addDocumentsBson(bson(json))
                          .build())
                  .getIndexedCount())
          .isEqualTo(1);
      awaitRpcDelivery();
    }

    /**
     * Completion can reach the client just before the dispatcher's delivery finally releases
     * admission.
     */
    private void awaitRpcDelivery() throws Exception {
      if (this.runtime.config().maxInFlightRequests() != 1) {
        return;
      }
      var dispatcherField = StandaloneGrpcServer.class.getDeclaredField("dispatcher");
      dispatcherField.setAccessible(true);
      RpcDispatcherTest.awaitAdmissionRelease((RpcDispatcher) dispatcherField.get(this.server));
    }

    private void upsertMany(String id, int count, java.util.function.IntFunction<String> document) {
      IntStream.range(0, (count + 999) / 1000)
          .forEach(
              batch -> {
                var documents =
                    IntStream.range(batch * 1000, Math.min(count, (batch + 1) * 1000))
                        .mapToObj(i -> bson(document.apply(i)))
                        .toList();
                assertThat(
                        this.docs
                            .upsert(
                                UpsertRequest.newBuilder()
                                    .setIndexId(id)
                                    .addAllDocumentsBson(documents)
                                    .build())
                            .getIndexedCount())
                    .isEqualTo(documents.size());
              });
    }

    private IndexStats stats(String id) {
      return this.catalog.getIndexStats(
          GetIndexStatsRequest.newBuilder().setIndexId(id).setRefresh(true).build());
    }

    private boolean hasOpenCursors(String id) {
      var generation =
          this.runtime.liveIndexes().getIndexById(new org.bson.types.ObjectId(id)).orElseThrow();
      return this.runtime.cursors().hasOpenCursors(generation.getGenerationId());
    }

    private IndexFieldStatsResponse fieldStats(String id, int size, String... paths)
        throws Exception {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      while (System.nanoTime() < deadline) {
        var result =
            this.catalog.getIndexFieldStats(
                GetIndexFieldStatsRequest.newBuilder()
                    .setIndexId(id)
                    .setPageSize(size)
                    .addAllPaths(List.of(paths))
                    .build());
        if (result.getState() == StatsCollectionState.STATS_COLLECTION_STATE_READY) {
          return result;
        }
        Thread.sleep(20);
      }
      throw new AssertionError("Field statistics did not finish");
    }

    private BsonDocument results(String id, String term) {
      return query(id, "{text:{path:'title',query:'" + term + "'}}");
    }

    private BsonDocument query(String id, String json) {
      return new RawBsonDocument(
          this.queries
              .search(QueryRequest.newBuilder().setIndexId(id).setQueryBson(bson(json)).build())
              .getBatchBson()
              .toByteArray());
    }

    @Override
    public void close() throws Exception {
      this.channel.shutdownNow();
      this.channel.awaitTermination(5, TimeUnit.SECONDS);
      try {
        this.server.close();
      } finally {
        this.runtime.close();
      }
    }
  }
}
