package com.xgen.mongot.standalone.runtime;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.protobuf.ByteString;
import com.xgen.mongot.config.backup.ConfigJournalV1;
import com.xgen.mongot.config.backup.JournalEditor;
import com.xgen.mongot.config.backup.JournalWriter;
import com.xgen.mongot.config.manager.GenerationReadLeases;
import com.xgen.mongot.standalone.catalog.IndexMigration;
import com.xgen.mongot.standalone.catalog.LocalIndexCatalog;
import com.xgen.mongot.standalone.catalog.StandaloneDefinitionValidator;
import com.xgen.mongot.standalone.config.StandaloneConfig;
import com.xgen.mongot.standalone.grpc.CreateIndexRequest;
import com.xgen.mongot.standalone.grpc.DocumentWriteConcern;
import com.xgen.mongot.standalone.grpc.DropIndexRequest;
import com.xgen.mongot.standalone.grpc.GetIndexMappingsRequest;
import com.xgen.mongot.standalone.grpc.GetIndexMappingsResponse;
import com.xgen.mongot.standalone.grpc.GetIndexStatsRequest;
import com.xgen.mongot.standalone.grpc.IndexType;
import com.xgen.mongot.standalone.grpc.IndexUpdateMode;
import com.xgen.mongot.standalone.grpc.UpdateIndexRequest;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.RawBsonDocument;
import org.bson.types.ObjectId;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class StandaloneSchemaUpdatesTest {
  private static final String ORIGINAL =
      "{numPartitions:2,mappings:{fields:{title:{type:'string'}}}}";
  private static final String UPDATED =
      "{numPartitions:2,mappings:{fields:{title:{type:'string'},tag:{type:'token'}}}}";
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  @Test
  public void recover_literalDateField_reopensBothIndexes() throws Exception {
    assertLiteralFieldSurvivesRestart("$date");
  }

  @Test
  public void recover_literalNumberLongField_reopensBothIndexes() throws Exception {
    assertLiteralFieldSurvivesRestart("$numberLong");
  }

  @Test
  public void recover_ordinaryDateField_reopensBothIndexes() throws Exception {
    assertLiteralFieldSurvivesRestart("date");
  }

  private void assertLiteralFieldSurvivesRestart(String field) throws Exception {
    String ordinary;
    String literal;
    try (var runtime = new StandaloneRuntime(config())) {
      ordinary = create(runtime, "ordinary");
      write(runtime, ordinary, "ordinary");
      literal = create(runtime, "literal", nestedField(field));
      write(runtime, literal, "literal");
    }

    try (var runtime = new StandaloneRuntime(config())) {
      ready(runtime, ordinary, 1);
      ready(runtime, literal, 1);
      assertThat(count(runtime, ordinary)).isEqualTo(1);
      assertThat(count(runtime, literal)).isEqualTo(1);
      assertLiteralField(runtime, literal, field);
    }
  }

  private static BsonDocument nestedField(String field) {
    // Construct the raw request without asking an Extended JSON parser to interpret the name.
    var child = BsonDocument.parse("{type:'number',representation:'int64'}");
    var parent =
        BsonDocument.parse("{type:'document'}").append("fields", new BsonDocument(field, child));
    return new BsonDocument("mappings", new BsonDocument("fields", new BsonDocument("p", parent)));
  }

  private static void assertLiteralField(StandaloneRuntime runtime, String id, String field) {
    var definition =
        new RawBsonDocument(runtime.describeIndex(id).getDesiredDefinitionBson().toByteArray());
    assertThat(
            definition
                .getDocument("mappings")
                .getDocument("fields")
                .getDocument("p")
                .getDocument("fields")
                .keySet())
        .containsExactly(field);
  }

  @Test
  public void recover_interruptedSchemaWithLiteralField_journalSurvivesSecondRestart()
      throws Exception {
    String id;
    try (var runtime = new StandaloneRuntime(config())) {
      id = create(runtime, "schema", "{mappings:{fields:{title:{type:'string'}}}}");
      write(runtime, id, "before");
      var addition = nestedField("$date");
      addition
          .getDocument("mappings")
          .getDocument("fields")
          .append("title", BsonDocument.parse("{type:'string'}"));
      runtime
          .updatesForTesting()
          .atCheckpoint(
              checkpoint -> {
                if (checkpoint == StandaloneIndexUpdates.Checkpoint.ACCEPTED) {
                  throw new IllegalStateException("Stopped after catalog acceptance");
                }
              });
      var request =
          UpdateIndexRequest.newBuilder()
              .setIndexId(id)
              .setExpectedRevision(1)
              .setDefinitionBson(
                  ByteString.copyFrom(StandaloneDefinitionValidator.encode(addition)))
              .build();
      assertThrows(IllegalStateException.class, () -> runtime.updateIndex(request));
      assertThat(runtime.catalog().getIndex(id).getDesiredRevision()).isEqualTo(2);
    }

    try (var runtime = new StandaloneRuntime(config())) {
      ready(runtime, id, 2);
      assertLiteralField(runtime, id, "$date");
      assertThat(count(runtime, id)).isEqualTo(1);
      write(runtime, id, "after");
    }
    try (var runtime = new StandaloneRuntime(config())) {
      ready(runtime, id, 2);
      assertLiteralField(runtime, id, "$date");
      assertThat(count(runtime, id)).isEqualTo(2);
    }
  }

  @Test
  public void recover_sortOnLiteralDate_verifiesPreparedAndStagedSeed() throws Exception {
    var root = config().dataPath();
    var fields =
        new BsonDocument("$date", BsonDocument.parse("{type:'number'}"))
            .append("b", BsonDocument.parse("{type:'number'}"));
    var definition =
        new BsonDocument("mappings", new BsonDocument("fields", fields))
            .append(
                "sort", new BsonDocument("$date", new BsonInt32(1)).append("b", new BsonInt32(-1)));
    IndexMigration migration;
    try (var runtime = new StandaloneRuntime(config())) {
      String id = create(runtime, "literal", definition);
      write(runtime, id, "preserved");
      fields.append("c", BsonDocument.parse("{type:'number'}"));
      runtime
          .updatesForTesting()
          .atCheckpoint(
              checkpoint -> {
                if (checkpoint == StandaloneIndexUpdates.Checkpoint.INSTALLED) {
                  throw new IllegalStateException("Stopped after seed installation");
                }
              });
      runtime
          .updatesForTesting()
          .startLegacyCopyForTesting(
              UpdateIndexRequest.newBuilder()
                  .setIndexId(id)
                  .setExpectedRevision(1)
                  .setDefinitionBson(
                      ByteString.copyFrom(StandaloneDefinitionValidator.encode(definition)))
                  .build());
      runtime.catalogChanged();
      await(() -> runtime.describeIndex(id).getLifecycleState().equals("FAILED"));
      migration = runtime.catalog().migration(id).orElseThrow();
    }

    IndexSeed.verifyPrepared(root, migration);
    try (var catalog = new LocalIndexCatalog(root)) {
      catalog.setMigration(migration.withState(IndexMigration.State.PREPARED, ""));
      StandaloneIndexUpdates.recover(root, catalog);
      assertThat(catalog.migration(migration.indexId()).orElseThrow().state())
          .isEqualTo(IndexMigration.State.PREPARED);
      var file = root.resolve("configJournal.json");
      var journal = ConfigJournalV1.fromFileIfExists(file).orElseThrow();
      new JournalWriter(file)
          .persist(JournalEditor.on(journal).addStaged(migration.target()).journal());
    }
    try (var catalog = new LocalIndexCatalog(root)) {
      StandaloneIndexUpdates.recover(root, catalog);
      assertThat(catalog.migration(migration.indexId()).orElseThrow().state())
          .isEqualTo(IndexMigration.State.STAGED);
    }
    try (var runtime = new StandaloneRuntime(config())) {
      ready(runtime, migration.indexId(), 2);
      assertThat(count(runtime, migration.indexId())).isEqualTo(1);
    }
  }

  @Test
  public void getIndexMappings_updatedStaticSchema_retriesBeforeInterpretingNewFieldInfo()
      throws Exception {
    assertExportAcrossUpdate(
        "{mappings:{fields:{n:{type:'number'}}},sort:{n:1}}",
        "{mappings:{fields:{n:{type:'number'},added:{type:'token'}}},sort:{n:1}}",
        "{_id:2,n:2,added:'new'}",
        "added");
  }

  @Test
  public void getIndexMappings_updatedDynamicSchema_cannotPublishNewFieldsUnderOldRevision()
      throws Exception {
    String original =
        "{mappings:{dynamic:true,fields:{n:{type:'number'},"
            + "s:{type:'document',dynamic:false,fields:{fixed:{type:'boolean'}}}}},sort:{n:1}}";
    var mappings =
        assertExportAcrossUpdate(
            original,
            original.replace("fixed:{", "added:{type:'number'},fixed:{"),
            "{_id:2,n:2,s:{added:20},future:true}",
            "future");
    assertThat(mappings.getDocument("fields").getDocument("s").getDocument("fields").keySet())
        .containsExactly("fixed", "added");
  }

  private BsonDocument assertExportAcrossUpdate(
      String original, String updated, String newDocument, String newField) throws Exception {
    try (var runtime = new StandaloneRuntime(config())) {
      String id = create(runtime, "export", original);
      var request = GetIndexMappingsRequest.newBuilder().setIndexId(id).build();
      var before = runtime.getIndexMappings(request);
      assertThat(before.getActiveRevision()).isEqualTo(1);
      assertThat(BsonDocument.parse(before.getMappingsJson()).getDocument("fields").keySet())
          .doesNotContain(newField);

      var attempts = new AtomicInteger();
      var after =
          exportAfterLeaseAcquisition(
              runtime,
              request.toBuilder().setGenerationId(before.getGenerationId()).build(),
              attempts,
              lease -> {
                // Publish between the export's first lease and its refresh. Both logical
                // readers use the same searchers and the preserving update keeps the lease live.
                if (attempts.get() == 1) {
                  runtime.updateIndex(update(id, 1, updated));
                  runtime
                      .ingestion()
                      .write(
                          id,
                          () -> 2L,
                          before.getGenerationId(),
                          List.of(bson(newDocument)),
                          false,
                          DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_VISIBLE);
                  assertThat(lease.retired()).isFalse();
                }
              });

      assertThat(attempts.get()).isEqualTo(2);
      assertThat(after.getGenerationId()).isEqualTo(before.getGenerationId());
      assertThat(after.getActiveRevision()).isEqualTo(2);
      var mappings = BsonDocument.parse(after.getMappingsJson());
      assertThat(mappings.getDocument("fields").keySet()).contains(newField);
      assertThat(BsonDocument.parse(after.getDefinitionJson()).getDocument("mappings"))
          .isEqualTo(mappings);
      return mappings;
    }
  }

  @Test
  public void getIndexMappings_updateAfterBothAcquisitions_releasesLeasesAndReturnsUnavailable()
      throws Exception {
    try (var runtime = new StandaloneRuntime(config())) {
      String id = create(runtime, "churn");
      String generation = runtime.describeIndex(id).getGenerationId();
      var request =
          GetIndexMappingsRequest.newBuilder().setIndexId(id).setGenerationId(generation).build();
      double baseline = activeReadLeases(runtime);
      var revisions = List.of(UPDATED, UPDATED.replace("tag:", "other:{type:'token'},tag:"));
      var attempts = new AtomicInteger();

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  exportAfterLeaseAcquisition(
                      runtime,
                      request,
                      attempts,
                      lease -> {
                        int attempt = attempts.get();
                        runtime.updateIndex(update(id, attempt, revisions.get(attempt - 1)));
                      }));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
      assertThat(attempts.get()).isEqualTo(2);
      assertThat(activeReadLeases(runtime)).isEqualTo(baseline);
      var fresh = runtime.getIndexMappings(request);
      assertThat(fresh.getGenerationId()).isEqualTo(generation);
      assertThat(fresh.getActiveRevision()).isEqualTo(3);
      assertThat(BsonDocument.parse(fresh.getMappingsJson()).getDocument("fields").keySet())
          .containsExactly("title", "tag", "other");
    }
  }

  @Test
  public void getIndexMappings_generationRetiredAfterAcquisition_releasesLeaseWithoutRetry()
      throws Exception {
    try (var runtime = new StandaloneRuntime(config())) {
      String id = create(runtime, "retired");
      var request = GetIndexMappingsRequest.newBuilder().setIndexId(id).build();
      double baseline = activeReadLeases(runtime);
      var attempts = new AtomicInteger();

      var error =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  exportAfterLeaseAcquisition(
                      runtime,
                      request,
                      attempts,
                      lease -> {
                        runtime
                            .ingestion()
                            .coordinate(
                                () ->
                                    runtime
                                        .catalog()
                                        .dropIndex(
                                            DropIndexRequest.newBuilder()
                                                .setIndexId(id)
                                                .setExpectedRevision(1)
                                                .build()));
                        runtime.reads().invalidate(id);
                        runtime.catalogChanged();
                        assertThat(lease.retired()).isTrue();
                      }));

      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
      assertThat(attempts.get()).isEqualTo(1);
      assertThat(activeReadLeases(runtime)).isEqualTo(baseline);
    }
  }

  private static GetIndexMappingsResponse exportAfterLeaseAcquisition(
      StandaloneRuntime runtime,
      GetIndexMappingsRequest request,
      AtomicInteger attempts,
      Consumer<GenerationReadLeases.Lease> afterAcquisition) {
    return runtime.getIndexMappings(
        request.getIndexId(),
        () -> {
          attempts.incrementAndGet();
          var lease = runtime.reads().acquire(request.getIndexId(), request.getGenerationId());
          try {
            afterAcquisition.accept(lease);
            return lease;
          } catch (RuntimeException | Error error) {
            lease.close();
            throw error;
          }
        });
  }

  private static double activeReadLeases(StandaloneRuntime runtime) throws Exception {
    return runtime.serviceStatus().getMetricsList().stream()
        .filter(metric -> metric.getName().equals("standalone.reads.active"))
        .findFirst()
        .orElseThrow()
        .getMeasurementsOrThrow("value");
  }

  @Test
  public void isGenerationReady_unpublishedCompatibleSchema_preservesLeaseUntilRebuild()
      throws Exception {
    try (var runtime = new StandaloneRuntime(config())) {
      String id = create(runtime, "pending-schema");
      try (var lease = runtime.reads().acquire(id, "")) {
        var generation = lease.index().getGenerationId();
        runtime
            .updatesForTesting()
            .atCheckpoint(
                point -> {
                  if (point == StandaloneIndexUpdates.Checkpoint.ACCEPTED) {
                    throw new IllegalStateException("Publication has not completed");
                  }
                });

        assertThrows(
            IllegalStateException.class, () -> runtime.updateIndex(update(id, 1, UPDATED)));

        assertThat(runtime.catalog().getIndex(id).getDesiredRevision()).isEqualTo(2);
        assertThat(lease.retired()).isFalse();
        assertThat(runtime.reads().isGenerationReady(generation)).isTrue();
        assertThat(
                assertThrows(StatusRuntimeException.class, () -> runtime.reads().acquire(id, ""))
                    .getStatus()
                    .getCode())
            .isEqualTo(Status.Code.UNAVAILABLE);

        runtime.updateIndex(
            update(id, 2, UPDATED).toBuilder()
                .setUpdateMode(IndexUpdateMode.INDEX_UPDATE_MODE_REBUILD_EMPTY)
                .build());

        assertThat(runtime.reads().isGenerationReady(generation)).isFalse();
      }
    }
  }

  @Test
  public void update_concurrentSchemasAndWrites_keepsPhysicalIdentityAndAllAcceptedWrites()
      throws Exception {
    try (var runtime = new StandaloneRuntime(config());
        var workers = Executors.newFixedThreadPool(2)) {
      String id = create(runtime, "concurrent");
      String physical = runtime.describeIndex(id).getGenerationId();
      var prepared = new CountDownLatch(2);
      var release = new CountDownLatch(1);
      runtime
          .updatesForTesting()
          .atCheckpoint(
              point -> {
                if (point == StandaloneIndexUpdates.Checkpoint.SCHEMA_PREPARED) {
                  prepared.countDown();
                  waitOn(release);
                }
              });
      var first = workers.submit(() -> tryUpdate(runtime, update(id, 1, UPDATED)));
      var second =
          workers.submit(
              () -> tryUpdate(runtime, update(id, 1, UPDATED.replace("tag:", "other:"))));
      try {
        assertThat(prepared.await(10, TimeUnit.SECONDS)).isTrue();
        write(runtime, id, "during-preparation");
        release.countDown();
        writeMany(runtime, id);

        assertThat(List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
            .containsExactly(true, false);
        assertThat(runtime.describeIndex(id).getGenerationId()).isEqualTo(physical);
        assertThat(runtime.describeIndex(id).getActiveRevision()).isEqualTo(2);
        assertThat(count(runtime, id)).isEqualTo(51);
        assertThat(runtime.catalog().schemas()).hasSize(1);
        assertThat(runtime.catalog().migrations()).isEmpty();
      } finally {
        release.countDown();
      }
    }
  }

  @Test
  public void
      update_durableSchemaBeforePublication_concurrentRetriesCompleteWithoutAnotherRevision()
          throws Exception {
    var prepared = new CountDownLatch(2);
    var release = new CountDownLatch(1);
    var interrupted = new java.util.concurrent.atomic.AtomicBoolean();
    try (var runtime = new StandaloneRuntime(config());
        var caller = Executors.newSingleThreadExecutor()) {
      String id = create(runtime, "retry");
      write(runtime, id, "kept");
      String physical = runtime.describeIndex(id).getGenerationId();
      runtime
          .updatesForTesting()
          .atCheckpoint(
              point -> {
                if (point == StandaloneIndexUpdates.Checkpoint.SCHEMA_PREPARED
                    && interrupted.get()) {
                  prepared.countDown();
                  waitOn(release);
                }
                if (point == StandaloneIndexUpdates.Checkpoint.ACCEPTED
                    && interrupted.compareAndSet(false, true)) {
                  throw new IllegalStateException("Interrupted after durable schema acceptance");
                }
              });
      try {
        assertThrows(
            IllegalStateException.class, () -> runtime.updateIndex(update(id, 1, UPDATED)));
        assertThat(runtime.catalog().getIndex(id).getDesiredRevision()).isEqualTo(2);
        assertThat(runtime.describeIndex(id).getGenerationId()).isEqualTo(physical);
        var retry = caller.submit(() -> runtime.updateIndex(update(id, 2, UPDATED)));
        assertThat(prepared.await(10, TimeUnit.SECONDS)).isTrue();
        release.countDown();
        assertThat(retry.get(10, TimeUnit.SECONDS).getDesiredRevision()).isEqualTo(2);
        ready(runtime, id, 2);

        assertThat(runtime.describeIndex(id).getGenerationId()).isEqualTo(physical);
        assertThat(runtime.catalog().getIndex(id).getDesiredRevision()).isEqualTo(2);
        assertThat(count(runtime, id)).isEqualTo(1);
        write(runtime, id, "new");
        assertThat(count(runtime, id)).isEqualTo(2);
      } finally {
        release.countDown();
      }
    }
  }

  @Test
  public void update_dropDuringPreparation_doesNotPublishSchemaOrBlockOtherIndexes()
      throws Exception {
    try (var runtime = new StandaloneRuntime(config());
        var worker = Executors.newSingleThreadExecutor()) {
      String id = create(runtime, "drop");
      var prepared = new CountDownLatch(1);
      var release = new CountDownLatch(1);
      runtime
          .updatesForTesting()
          .atCheckpoint(
              point -> {
                if (point == StandaloneIndexUpdates.Checkpoint.SCHEMA_PREPARED) {
                  prepared.countDown();
                  waitOn(release);
                }
              });
      var updating =
          worker.submit(
              () ->
                  assertThrows(
                      StatusRuntimeException.class,
                      () -> runtime.updateIndex(update(id, 1, UPDATED))));
      try {
        assertThat(prepared.await(10, TimeUnit.SECONDS)).isTrue();
        runtime
            .ingestion()
            .coordinate(
                () ->
                    runtime
                        .catalog()
                        .dropIndex(
                            DropIndexRequest.newBuilder()
                                .setIndexId(id)
                                .setExpectedRevision(1)
                                .build()));
        runtime.catalogChanged();
        String healthy = create(runtime, "healthy");
        release.countDown();

        assertThat(updating.get(10, TimeUnit.SECONDS).getStatus().getCode())
            .isAnyOf(Status.Code.NOT_FOUND, Status.Code.UNAVAILABLE, Status.Code.ABORTED);
        assertThat(runtime.catalog().schemas()).isEmpty();
        assertThat(runtime.describeIndex(healthy).getLifecycleState()).isEqualTo("READY");
      } finally {
        release.countDown();
      }
    }
  }

  @Test
  public void update_explicitResetAfterSchemaPublication_allocatesNewStorageOnlyForTheReset()
      throws Exception {
    String id;
    String reset;
    try (var runtime = new StandaloneRuntime(config())) {
      id = create(runtime, "reset");
      write(runtime, id, "kept");
      String physical = runtime.describeIndex(id).getGenerationId();
      runtime.updateIndex(update(id, 1, UPDATED));
      assertThat(runtime.describeIndex(id).getGenerationId()).isEqualTo(physical);
      runtime.updateIndex(
          update(id, 2, UPDATED).toBuilder()
              .setUpdateMode(IndexUpdateMode.INDEX_UPDATE_MODE_REBUILD_EMPTY)
              .build());
      runtime.catalogChanged();
      ready(runtime, id, 3);
      reset = runtime.describeIndex(id).getGenerationId();

      assertThat(reset).isNotEqualTo(physical);
      assertThat(runtime.catalog().schemas()).isEmpty();
      assertThat(count(runtime, id)).isEqualTo(0);
      write(runtime, id, "new");
    }
    try (var runtime = new StandaloneRuntime(config())) {
      ready(runtime, id, 3);
      assertThat(runtime.describeIndex(id).getGenerationId()).isEqualTo(reset);
      assertThat(count(runtime, id)).isEqualTo(1);
    }
  }

  @Test
  public void recover_missingCommitAfterSchemaUpdate_failsTheSamePhysicalIndexWithoutEmptyRecovery()
      throws Exception {
    String id;
    com.xgen.mongot.index.definition.IndexDefinitionGeneration physical;
    try (var runtime = new StandaloneRuntime(config())) {
      id = create(runtime, "damaged");
      write(runtime, id, "kept");
      runtime.updateIndex(update(id, 1, UPDATED));
      write(runtime, id, "new");
      physical =
          runtime
              .liveIndexes()
              .getIndexById(new ObjectId(id))
              .orElseThrow()
              .getDefinitionGeneration();
    }
    try (var files = Files.list(IndexSeed.path(config().dataPath(), physical).resolve("0"))) {
      Files.delete(
          files
              .filter(path -> path.getFileName().toString().startsWith("segments_"))
              .findFirst()
              .orElseThrow());
    }
    try (var runtime = new StandaloneRuntime(config())) {
      await(() -> runtime.describeIndex(id).getLifecycleState().equals("FAILED"));
      String healthy = create(runtime, "healthy");

      assertThat(runtime.describeIndex(id).getGenerationId())
          .isEqualTo(physical.getGenerationId().uniqueString());
      assertThat(runtime.catalog().getIndex(id).getDesiredRevision()).isEqualTo(2);
      assertThat(runtime.describeIndex(healthy).getLifecycleState()).isEqualTo("READY");
      assertThrows(
          java.io.IOException.class, () -> IndexSeed.verifyExisting(config().dataPath(), physical));
    }
  }

  private static boolean tryUpdate(StandaloneRuntime runtime, UpdateIndexRequest request) {
    try {
      runtime.updateIndex(request);
      return true;
    } catch (StatusRuntimeException error) {
      assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.ABORTED);
      return false;
    }
  }

  private static void writeMany(StandaloneRuntime runtime, String id) {
    for (int i = 0; i < 50; i++) {
      write(runtime, id, "write-" + i);
    }
  }

  private static void write(StandaloneRuntime runtime, String id, String key) {
    runtime
        .ingestion()
        .write(
            id,
            () -> runtime.catalog().getIndex(id).getDesiredRevision(),
            "",
            List.of(bson("{_id:'" + key + "',title:'coffee',tag:'new',other:'new'}")),
            false,
            DocumentWriteConcern.DOCUMENT_WRITE_CONCERN_COMMITTED);
  }

  private StandaloneConfig config() {
    return StandaloneConfig.development(this.folder.getRoot().toPath(), 0);
  }

  private static String create(StandaloneRuntime runtime, String name) throws Exception {
    return create(runtime, name, ORIGINAL);
  }

  private static String create(StandaloneRuntime runtime, String name, String definition)
      throws Exception {
    return create(runtime, name, BsonDocument.parse(definition));
  }

  private static String create(StandaloneRuntime runtime, String name, BsonDocument definition)
      throws Exception {
    String id =
        runtime
            .catalog()
            .createIndex(
                CreateIndexRequest.newBuilder()
                    .setName(name)
                    .setType(IndexType.INDEX_TYPE_SEARCH)
                    .setDefinitionBson(
                        ByteString.copyFrom(StandaloneDefinitionValidator.encode(definition)))
                    .build())
            .getIndexId();
    runtime.catalogChanged();
    ready(runtime, id, 1);
    return id;
  }

  private static UpdateIndexRequest update(String id, long revision, String definition) {
    return UpdateIndexRequest.newBuilder()
        .setIndexId(id)
        .setExpectedRevision(revision)
        .setDefinitionBson(bson(definition))
        .build();
  }

  private static long count(StandaloneRuntime runtime, String id) throws Exception {
    return runtime
        .statistics()
        .summary(GetIndexStatsRequest.newBuilder().setIndexId(id).setRefresh(true).build())
        .get(10, TimeUnit.SECONDS)
        .getDocumentCount();
  }

  private static void ready(StandaloneRuntime runtime, String id, long revision) throws Exception {
    await(
        () ->
            runtime.describeIndex(id).getLifecycleState().equals("READY")
                && runtime.describeIndex(id).getActiveRevision() == revision);
  }

  private static void await(BooleanSupplier condition) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("Schema update did not converge");
      }
      Thread.sleep(20);
    }
  }

  private static void waitOn(CountDownLatch latch) {
    try {
      if (!latch.await(10, TimeUnit.SECONDS)) {
        throw new AssertionError("Publication was blocked by preparation");
      }
    } catch (InterruptedException error) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(error);
    }
  }

  private static ByteString bson(String json) {
    return ByteString.copyFrom(StandaloneDefinitionValidator.encode(BsonDocument.parse(json)));
  }
}
