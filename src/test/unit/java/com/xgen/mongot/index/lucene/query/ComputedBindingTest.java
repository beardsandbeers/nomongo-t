package com.xgen.mongot.index.lucene.query;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.mongot.index.lucene.query.ComputedFieldFixtures.document;
import static com.xgen.mongot.index.lucene.query.ComputedFieldFixtures.label;
import static com.xgen.mongot.index.lucene.query.ComputedFieldFixtures.labels;
import static com.xgen.mongot.index.lucene.query.ComputedFieldFixtures.tagged;
import static com.xgen.mongot.index.lucene.query.ComputedFieldFixtures.tokenFields;
import static org.junit.Assert.assertThrows;

import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.QueryCancellation;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.BytesRef;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.junit.Test;

public class ComputedBindingTest {
  @Test
  public void values_tokenMatchAndRepeatedNumber_preservesResultsAcrossLeavesAndRewinds()
      throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("mappings", BsonDocument.parse("{fields:{country:{type:'token'}}}"));
    definition.put("storedSource", BsonDocument.parse("{include:['units']}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var stats = new ComputedBinding.Stats();
    var fields =
        new ComputedBinding(
            ComputedFields.parse(
                BsonDocument.parse(
                    """
                    {value:{$add:['$units',{$cond:[{$eq:['$country','US']},10,0]},1]},
                     matches:{$and:[{$eq:['$country','US']},{$ne:['$country','CA']}]}}
                    """)),
            index,
            true,
            true,
            stats);
    var column =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("country"), Optional.empty());
    var us = document("lot", "{units:2}");
    us.add(new SortedSetDocValuesField(column, new BytesRef("US")));
    var ca = document("lot", "{units:2}");
    ca.add(new SortedSetDocValuesField(column, new BytesRef("CA")));

    try (var dir = new ByteBuffersDirectory();
        var writer =
            new IndexWriter(dir, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      writer.addDocument(ca);
      writer.addDocument(us);
      writer.addDocument(ca);
      writer.commit();
      writer.addDocument(us);
      writer.commit();
      writer.addDocument(new Document());
      try (var reader = DirectoryReader.open(writer)) {
        var first = fields.values("value", reader.leaves().getFirst());
        var second = fields.values("matches", reader.leaves().get(1));
        var empty = new CountingTokenReader(reader.leaves().getLast().reader());
        var absent = fields.values("matches", empty.getContext());

        var values = List.of(first.get(0), first.get(1), first.get(2), first.get(1));
        boolean matched = second.get(0).asBoolean().getValue();
        boolean missing = absent.get(0).asBoolean().getValue();

        assertThat(values)
            .containsExactly(
                new BsonInt32(3), new BsonInt32(13), new BsonInt32(3), new BsonInt32(13))
            .inOrder();
        assertThat(matched).isTrue();
        assertThat(missing).isFalse();
        assertThat(empty.opens).isEqualTo(0);
        assertThat(empty.dictionaries).isEqualTo(0);
        assertThat(stats.reads.sum()).isEqualTo(4);
      }
    }
  }

  @Test
  public void values_manyAbsentLiterals_opensOneTokenColumn() throws Exception {
    var fields = tokenBinding(tokenDisjunction("absent", 500));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(labels("present", 64));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var values = fields.values("priority", leaf.getContext());

        var result = values.get(0);

        assertThat(result).isEqualTo(new BsonInt32(0));
        assertThat(leaf.opens).isEqualTo(1);
        assertThat(leaf.visits).isEqualTo(0);
      }
    }
  }

  @Test
  public void values_manyPresentLiterals_scansArrayOnceAndResetsOnRewind() throws Exception {
    var fields = tokenBinding(tokenDisjunction("z", 500));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(labels("a", 10_000));
      writer.addDocument(labels("z", 500));
      writer.addDocument(new Document());
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var values = fields.values("priority", leaf.getContext());

        var miss = values.get(0);
        int visitsAfterMiss = leaf.visits;
        var hit = values.get(1);
        int visitsAfterHit = leaf.visits;
        var replay = List.of(values.get(2), values.get(0), values.get(1));

        assertThat(miss).isEqualTo(new BsonInt32(0));
        assertThat(visitsAfterMiss).isAtMost(10_000);
        assertThat(hit).isEqualTo(new BsonInt32(1));
        assertThat(visitsAfterHit).isAtMost(10_001);
        assertThat(replay)
            .containsExactly(new BsonInt32(0), new BsonInt32(0), new BsonInt32(1))
            .inOrder();
        assertThat(leaf.opens).isEqualTo(2);
        assertThat(leaf.visits).isAtMost(20_002);
      }
    }
  }

  @Test
  public void values_lateTokenReader_findsAnEarlierOrdinalThroughAReference() throws Exception {
    var fields =
        tokenFields(
            """
            {last:{$eq:['$labels','z0']}, first:{$eq:['$labels','A0']}, alias:'$first',
             unused:{$eq:['$labels','m0']}}
            """);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      var first = labels("a", 1);
      first.add(label("z0"));
      writer.addDocument(first);
      writer.addDocument(labels("m", 1));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var last = fields.values("last", leaf.getContext());

        boolean original = last.get(0).asBoolean().getValue();
        int lookupsBeforeAlias = leaf.lookups;
        var alias = fields.values("alias", leaf.getContext());
        boolean aliasHit = alias.get(0).asBoolean().getValue();
        boolean aliasMiss = alias.get(1).asBoolean().getValue();
        boolean lastMiss = last.get(1).asBoolean().getValue();

        assertThat(original).isTrue();
        assertThat(lookupsBeforeAlias).isEqualTo(1);
        assertThat(aliasHit).isTrue();
        assertThat(aliasMiss).isFalse();
        assertThat(lastMiss).isFalse();
        assertThat(leaf.lookups).isEqualTo(2);
        assertThat(leaf.opens).isAtMost(2);
      }
    }
  }

  @Test
  public void values_tokenReadersHandedOffTogether_shareTheWholeScan() throws Exception {
    var fields = tokenFields("{a:{$eq:['$labels','z0']},b:{$eq:['$labels','z1']}}");
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig());
        var executor = Executors.newSingleThreadExecutor()) {
      writer.addDocument(labels("a", 512));
      writer.addDocument(labels("z", 2));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var a = fields.values("a", leaf.getContext());
        var b = fields.values("b", leaf.getContext());

        var result = executor.submit(() -> List.of(a.get(0), b.get(0), b.get(1), a.get(1))).get();

        assertThat(result)
            .containsExactly(
                BsonBoolean.FALSE, BsonBoolean.FALSE, BsonBoolean.TRUE, BsonBoolean.TRUE)
            .inOrder();
        assertThat(leaf.opens).isEqualTo(1);
        assertThat(leaf.lookups).isEqualTo(2);
        assertThat(leaf.visits).isEqualTo(514);
      }
    }
  }

  @Test
  public void values_tokenReadersOnDifferentWorkers_keepSeparatePositions() throws Exception {
    var fields = tokenBinding("{$eq:['$labels','z0']}");
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig());
        var executor = Executors.newSingleThreadExecutor()) {
      writer.addDocument(labels("a", 2));
      writer.addDocument(labels("z", 1));
      writer.addDocument(labels("b", 1));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var main = fields.values("priority", leaf.getContext());
        var other = fields.values("priority", leaf.getContext());

        var mainHit = main.get(1);
        var otherMiss = executor.submit(() -> other.get(0)).get();
        var mainMiss = main.get(2);
        var otherHit = executor.submit(() -> other.get(1)).get();

        assertThat(mainHit).isEqualTo(new BsonInt32(1));
        assertThat(otherMiss).isEqualTo(new BsonInt32(0));
        assertThat(mainMiss).isEqualTo(new BsonInt32(0));
        assertThat(otherHit).isEqualTo(new BsonInt32(1));
        assertThat(leaf.opens).isEqualTo(2);
        assertThat(leaf.lookups).isEqualTo(2);
        assertThat(leaf.visits).isEqualTo(5);
      }
    }
  }

  @Test
  public void values_deepRewinds_preserveSparseHitsWhenSwitchingTerms() throws Exception {
    var fields = tokenFields("{a:{$eq:['$labels','A']}, b:{$ne:['$labels','b']}}");
    var field =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("labels"), Optional.empty());
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writeSparseLabels(writer, field);
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader(), field);
        var a = fields.values("a", leaf.getContext());
        var b = fields.values("b", leaf.getContext());

        var forward = List.of(a.get(255), b.get(200));
        // Both readers have passed the matching documents. Seeking to 0 overshoots to 10.
        var rewind = List.of(a.get(0), a.get(9), a.get(10), b.get(20));
        var deepRewind = List.of(a.get(110), a.get(10), b.get(120), b.get(20));

        assertThat(forward).containsExactly(BsonBoolean.FALSE, BsonBoolean.TRUE).inOrder();
        assertThat(rewind)
            .containsExactly(
                BsonBoolean.FALSE, BsonBoolean.FALSE, BsonBoolean.TRUE, BsonBoolean.FALSE)
            .inOrder();
        assertThat(deepRewind)
            .containsExactly(
                BsonBoolean.FALSE, BsonBoolean.TRUE, BsonBoolean.TRUE, BsonBoolean.FALSE)
            .inOrder();
        assertThat(leaf.opens).isEqualTo(0);
        assertThat(leaf.seeks).isEqualTo(2);
        assertThat(leaf.dictionaries).isAtMost(2);
        assertThat(leaf.postings).isAtMost(6);
      }
    }
  }

  @Test
  public void tokenTerms_reboundDualScope_keysAreExactAndTermsRespectTheNormalizer()
      throws Exception {
    var fields =
        ComputedFields.parse(
            BsonDocument.parse(
                """
                {root:{$eq:['$items.country','US']},lower:{$eq:['us','$items.country']},
                 'items.child':{$ne:['US','$items.country']}}
                """));
    var key = fields.tokenMatches("root").iterator().next();
    var lower = fields.tokenMatches("lower").iterator().next();
    var copy = new ComputedFields.TokenMatch("items.country", "US");

    var first = dualScope(fields, "lowercase", "none");
    var second = dualScope(fields, "none", "lowercase");

    assertThat(first.tokenTerms("root").get(copy)).isNull();
    assertThat(first.tokenTerms("root").get(key).text()).isEqualTo("us");
    assertThat(first.tokenTerms("root").get(key))
        .isSameInstanceAs(first.tokenTerms("lower").get(lower));
    assertThat(first.tokenTerms("items.child").get(key).text()).isEqualTo("US");
    assertThat(second.tokenTerms("root").get(key).text()).isEqualTo("US");
    assertThat(second.tokenTerms("lower").get(lower).text()).isEqualTo("us");
    // Exact normalization keeps two terms, but both must address the same worker column.
    assertThat(second.tokenTerms("root").get(key).field())
        .isSameInstanceAs(second.tokenTerms("lower").get(lower).field());
    assertThat(second.tokenTerms("items.child").get(key).text()).isEqualTo("us");
    assertThat(second.tokenTerms("items.child").get(key).field())
        .isNotEqualTo(second.tokenTerms("lower").get(lower).field());
  }

  private static ComputedBinding dualScope(ComputedFields fields, String root, String child)
      throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{items:[
              {type:'document',fields:{country:{type:'token',normalizer:'%s'}}},
              {type:'embeddedDocuments',fields:{country:{type:'token',normalizer:'%s'}}}]}}
            """
                .formatted(root, child)));
    return new ComputedBinding(fields, SearchIndexDefinition.fromBson(definition), true, true);
  }

  @Test
  public void values_interruptedIndexedBatch_reusesResolvedTermsAndAcceptsLateReaders()
      throws Exception {
    var fields = tokenFields("{a:" + tokenDisjunction("z", 129) + ", b:{$eq:['$labels','late']}}");
    var field =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("labels"), Optional.empty());
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(List.of(label("late"), new StringField(field, "late", Field.Store.NO)));
      writer.addDocument(List.of(label("z128"), new StringField(field, "z128", Field.Store.NO)));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader(), field);
        var first = fields.values("a", leaf.getContext());

        try (var ignored = cancelWhen(() -> leaf.seeks >= 64)) {
          assertThrows(QueryCancellation.OwnerClosedException.class, () -> first.get(0));
        }
        int seeksAtCancellation = leaf.seeks;
        var resumed = List.of(first.get(0), first.get(1));
        int seeksAfterRetry = leaf.seeks;
        int dictionariesAfterRetry = leaf.dictionaries;
        var late = fields.values("b", leaf.getContext());
        var results = List.of(late.get(0), first.get(0), late.get(1));

        assertThat(seeksAtCancellation).isEqualTo(64);
        assertThat(resumed).containsExactly(BsonBoolean.FALSE, BsonBoolean.TRUE).inOrder();
        assertThat(seeksAfterRetry).isEqualTo(129);
        assertThat(dictionariesAfterRetry).isEqualTo(2);
        assertThat(results)
            .containsExactly(BsonBoolean.TRUE, BsonBoolean.FALSE, BsonBoolean.FALSE)
            .inOrder();
        assertThat(leaf.seeks).isEqualTo(130);
        assertThat(leaf.postings).isAtMost(3);
        assertThat(leaf.opens).isEqualTo(0);
      }
    }
  }

  @Test
  public void values_cancelledIndexedBatch_servesResolvedHitAndMissBeforeResuming()
      throws Exception {
    // Sorted terms start with z0 and z1 and end with z99. Cancel between those groups.
    var fields =
        tokenFields(
            "{batch:"
                + tokenDisjunction("z", 129)
                + ", hit:{$eq:['$labels','Z0']}, miss:{$eq:['$labels','Z1']},"
                + " tail:{$eq:['$labels','Z99']}}");
    var field =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("labels"), Optional.empty());
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(List.of(label("z0"), new StringField(field, "z0", Field.Store.NO)));
      writer.addDocument(List.of(label("z99"), new StringField(field, "z99", Field.Store.NO)));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader(), field);
        var batch = fields.values("batch", leaf.getContext());

        try (var ignored = cancelWhen(() -> leaf.seeks >= 64)) {
          assertThrows(QueryCancellation.OwnerClosedException.class, () -> batch.get(0));
        }
        var interrupted = leaf.snapshot();
        var hit = fields.values("hit", leaf.getContext()).get(0);
        var miss = fields.values("miss", leaf.getContext()).get(0);
        var afterAliases = leaf.snapshot();
        var tail = fields.values("tail", leaf.getContext()).get(1);
        var resumed = leaf.snapshot();
        var results = List.of(batch.get(0), batch.get(1));

        assertThat(interrupted.seeks()).isEqualTo(64);
        assertThat(interrupted.postings()).isEqualTo(1);
        assertThat(hit).isEqualTo(BsonBoolean.TRUE);
        assertThat(miss).isEqualTo(BsonBoolean.FALSE);
        assertThat(afterAliases).isEqualTo(interrupted);
        assertThat(tail).isEqualTo(BsonBoolean.TRUE);
        assertThat(resumed.seeks()).isEqualTo(129);
        assertThat(resumed.dictionaries()).isEqualTo(interrupted.dictionaries() + 1);
        assertThat(resumed.postings()).isEqualTo(2);
        assertThat(results).containsExactly(BsonBoolean.TRUE, BsonBoolean.TRUE).inOrder();
        assertThat(leaf.snapshot()).isEqualTo(resumed);
      }
    }
  }

  @Test
  public void values_interruptedDictionarySetup_retriesWithoutPartialOrdinals() throws Exception {
    var fields = tokenBinding(tokenDisjunction("z", 129));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(labels("z", 129));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var values = fields.values("priority", leaf.getContext());

        try (var ignored = cancelWhen(() -> leaf.lookups >= 64)) {
          assertThrows(QueryCancellation.OwnerClosedException.class, () -> values.get(0));
        }
        int lookupsAtCancellation = leaf.lookups;
        int visitsAtCancellation = leaf.visits;
        var resumed = values.get(0);

        assertThat(lookupsAtCancellation).isEqualTo(64);
        assertThat(visitsAtCancellation).isEqualTo(0);
        assertThat(resumed).isEqualTo(new BsonInt32(1));
        assertThat(leaf.opens).isEqualTo(1);
        assertThat(leaf.visits).isEqualTo(1);
      }
    }
  }

  @Test
  public void values_interruptedTokenScan_keepsIndependentAccessorsAndResumes() throws Exception {
    var fields = tokenBinding("{$eq:['$labels','z0']}");
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      writer.addDocument(labels("z", 1));
      writer.addDocument(labels("a", 2049));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var first = fields.values("priority", leaf.getContext());
        var second = fields.values("priority", leaf.getContext());

        var initial = first.get(0);
        try (var ignored = cancelWhen(() -> true)) {
          assertThrows(QueryCancellation.OwnerClosedException.class, () -> first.get(1));
        }
        var interrupted = leaf.snapshot();
        var independent = second.get(0);
        var afterIndependentRead = leaf.snapshot();
        var resumed = first.get(1);

        assertThat(initial).isEqualTo(new BsonInt32(1));
        assertThat(interrupted.opens()).isEqualTo(1);
        assertThat(interrupted.visits()).isGreaterThan(1);
        assertThat(interrupted.visits()).isLessThan(2050);
        assertThat(independent).isEqualTo(new BsonInt32(1));
        assertThat(afterIndependentRead.opens()).isEqualTo(2);
        assertThat(afterIndependentRead.visits()).isEqualTo(interrupted.visits() + 1);
        assertThat(resumed).isEqualTo(new BsonInt32(0));
        assertThat(leaf.opens).isEqualTo(2);
        assertThat(leaf.visits).isEqualTo(2051);
      }
    }
  }

  @Test
  public void values_outOfOrderAndRepeatedLiterals_remembersEarlierMatches() throws Exception {
    var fields =
        tokenBinding(
            """
            {$and:[{$eq:['$labels','z0']},{$ne:['$labels','m0']},
              {$eq:['A0','$labels']},{$eq:['$labels','a0']},{$eq:['$labels','z0']}]}
            """);
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      var first = labels("a", 1);
      first.add(label("z0"));
      writer.addDocument(first);
      writer.addDocument(labels("m", 1));
      writer.addDocument(labels("z", 1));
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader());
        var values = fields.values("priority", leaf.getContext());

        var initial = values.get(0);
        int visitsAfterFirst = leaf.visits;
        var results = List.of(values.get(1), values.get(2), values.get(0));

        assertThat(initial).isEqualTo(new BsonInt32(1));
        assertThat(visitsAfterFirst).isEqualTo(2);
        assertThat(results)
            .containsExactly(new BsonInt32(0), new BsonInt32(0), new BsonInt32(1))
            .inOrder();
      }
    }
  }

  private static void writeSparseLabels(IndexWriter writer, String field) throws IOException {
    for (int id = 0; id < 256; id++) {
      var token = id == 10 ? "a" : id == 20 ? "b" : "other";
      writer.addDocument(List.of(label(token), new StringField(field, token, Field.Store.NO)));
    }
  }

  private static QueryCancellation.Scope cancelWhen(BooleanSupplier shouldCancel) {
    return QueryCancellation.withAdditionalCheck(
        () -> {
          if (shouldCancel.getAsBoolean()) {
            throw new QueryCancellation.OwnerClosedException();
          }
        });
  }

  private static String tokenDisjunction(String prefix, int count) {
    return IntStream.range(0, count)
        .mapToObj(i -> "{$eq:['$labels','" + prefix + i + "']}")
        .collect(Collectors.joining(",", "{$or:[", "]}"));
  }

  private static ComputedBinding tokenBinding(String condition) throws Exception {
    return tokenFields("{priority:{$cond:[" + condition + ",1,0]}}");
  }

  @Test
  public void bind_tokenConditions_rejectsShadowedPathsInSameScope() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse("{fields:{country:{type:'token'},'address.city':{type:'token'}}}"));
    var index = SearchIndexDefinition.fromBson(definition);
    var exact = ComputedFields.parse(BsonDocument.parse("{v:{$eq:['$country','US']},country:1}"));
    var ancestor =
        ComputedFields.parse(BsonDocument.parse("{address:1,v:{$ne:['Paris','$address.city']}}"));

    var exactError =
        assertThrows(
            InvalidQueryException.class, () -> new ComputedBinding(exact, index, false, false));
    var ancestorError =
        assertThrows(
            InvalidQueryException.class, () -> new ComputedBinding(ancestor, index, false, false));

    assertThat(exactError).hasMessageThat().contains("computed field country");
    assertThat(ancestorError).hasMessageThat().contains("Cannot traverse computed scalar address");
  }

  @Test
  public void bind_dynamicChildToken_rejectsParentPathEvenInUnselectedBranch() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{country:{type:'token'},
                items:{type:'embeddedDocuments',dynamic:{typeSet:'labels'}}}}
            """));
    definition.put("typeSets", BsonArray.parse("[{name:'labels',types:[{type:'token'}]}]"));
    var index = SearchIndexDefinition.fromBson(definition);
    var fields =
        ComputedFields.parse(
            BsonDocument.parse("{'items.v':{$cond:[false,{$eq:['$country','US']},0]}}"));

    var error =
        assertThrows(
            InvalidQueryException.class, () -> new ComputedBinding(fields, index, false, false));

    assertThat(error).hasMessageThat().contains("across document scopes");
  }

  @Test
  public void bind_tokenConditions_requireTokenMappingAndSameScope() throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings",
        BsonDocument.parse(
            """
            {fields:{label:{type:'string'},offers:{type:'embeddedDocuments',
              fields:{country:{type:'token'}}}}}
            """));
    definition.put("storedSource", BsonBoolean.TRUE);
    var index = SearchIndexDefinition.fromBson(definition);
    var unmapped =
        ComputedFields.parse(BsonDocument.parse("{v:{$cond:[false,{$eq:['$label','US']},0]}}"));
    var crossScope = ComputedFields.parse(BsonDocument.parse("{v:{$eq:['$offers.country','US']}}"));

    var unmappedError =
        assertThrows(
            InvalidQueryException.class, () -> new ComputedBinding(unmapped, index, false, false));
    var crossScopeError =
        assertThrows(
            InvalidQueryException.class,
            () -> new ComputedBinding(crossScope, index, false, false));

    assertThat(unmappedError).hasMessageThat().contains("indexed as token");
    assertThat(crossScopeError).hasMessageThat().contains("across document scopes");
  }

  @Test
  public void scopedSort_siblingKeysRevisitChildBlocks_boundsReaderOpens() throws Exception {
    assertScopedTokenWork(4, 1, 1);
  }

  @Test
  public void scopedSort_wideChildBlocks_boundsReaderOpens() throws Exception {
    assertScopedTokenWork(257, 1, 1);
  }

  @Test
  public void scopedSort_alternatingTermsInWideChildBlocks_boundsPostingsStarts() throws Exception {
    assertScopedTokenWork(257, 2, 1);
  }

  @Test
  public void scopedSort_alternatingTermsAcrossColumns_boundsEveryChildPass() throws Exception {
    assertScopedTokenWork(257, 2, 8);
  }

  private static void assertScopedTokenWork(int childCount, int termsPerField, int columns)
      throws Exception {
    var owner = FieldPath.parse("lots");
    var mappings = BsonDocument.parse("{fields:{lots:{type:'embeddedDocuments',fields:{}}}}");
    var mapped = mappings.getDocument("fields").getDocument("lots").getDocument("fields");
    var fields = new ArrayList<String>();
    var tests = new BsonArray();
    for (int i = 0; i < columns; i++) {
      String name = "tag" + i;
      mapped.put(name, BsonDocument.parse("{type:'token'}"));
      String path = "lots." + name;
      fields.add(
          FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse(path), Optional.of(owner)));
      tests.add(BsonDocument.parse("{$eq:['$" + path + "','ok']}"));
      if (termsPerField == 2) {
        tests.add(BsonDocument.parse("{$eq:['$" + path + "','backup']}"));
      }
    }
    var condition = tests.size() == 1 ? tests.getFirst() : new BsonDocument("$or", tests);
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put("mappings", mappings);
    var roots = HasRootQueryFactory.ROOT_DOCUMENTS_QUERY;
    var children = (TermQuery) EmbeddedDocumentQueryFactory.parentFilter(Optional.of(owner));
    try (var dir = new ByteBuffersDirectory();
        var writer = new IndexWriter(dir, new IndexWriterConfig())) {
      for (int parent = 0; parent < 6; parent++) {
        // Parent 2 must match solely through the second term, outside the trailing 64 docs.
        boolean backup = termsPerField == 2 && parent == 2;
        int matchAt = backup ? childCount / 2 : 0;
        String matchingTag = backup ? "backup" : "ok";
        for (int child = 0; child < childCount; child++) {
          var doc = tagged(children.getTerm(), "child", child);
          for (int i = 0; i < fields.size(); i++) {
            // Mix dense runs, long gaps, and a hit only in the last column.
            String value;
            if (columns > 1 && (parent == 0 || parent == 4) && child % columns == i) {
              value = (child / columns) % 2 == 0 ? "ok" : "backup";
            } else if (i == columns - 1 && child == matchAt && parent % 2 == 0) {
              value = matchingTag;
            } else {
              value = "other";
            }
            doc.add(new SortedSetDocValuesField(fields.get(i), new BytesRef(value)));
            doc.add(new StringField(fields.get(i), value, Field.Store.NO));
          }
          writer.addDocument(doc);
        }
        writer.addDocument(tagged(roots.getTerm(), "root", parent));
      }
      try (var reader = DirectoryReader.open(writer)) {
        var leaf = new CountingTokenReader(reader.leaves().getFirst().reader(), fields);
        var declarations = new BsonDocument();
        for (int i = 0; i < 4; i++) {
          declarations.put(
              "lots.k" + i,
              new BsonDocument(
                  "$cond", new BsonArray(List.of(condition, new BsonInt32(1), new BsonInt32(0)))));
        }
        var binding =
            new ComputedBinding(
                ComputedFields.parse(declarations),
                SearchIndexDefinition.fromBson(definition),
                true,
                true);
        var keys = new SortField[4];
        for (int i = 0; i < keys.length; i++) {
          keys[i] =
              binding.scopedSort(
                  FieldPath.parse("lots.k" + i),
                  UserFieldSortOptions.DEFAULT_DESC,
                  owner,
                  children,
                  leaf);
        }

        var hits = new IndexSearcher(leaf).search(roots, 6, new Sort(keys)).scoreDocs;

        assertThat(hits).hasLength(6);
        for (int i = 0; i < hits.length; i++) {
          var hit = (FieldDoc) hits[i];
          int parent = hit.doc / (childCount + 1);
          assertThat(parent % 2).isEqualTo(i < 3 ? 0 : 1);
          assertThat(hit.fields)
              .asList()
              .containsExactlyElementsIn(
                  Collections.nCopies(keys.length, new BsonInt64(i < 3 ? 1 : 0)));
        }
        assertThat(leaf.opens).isEqualTo(0);
        assertThat(leaf.seeks).isEqualTo(tests.size());
        assertThat(leaf.dictionaries).isAtMost(2 * columns);
        assertThat(leaf.visits).isEqualTo(0);
        // One start per target and extra pass over a parent, regardless of child count.
        assertThat(leaf.postings).isAtMost(tests.size() * 6 * (keys.length - 2));
      }
    }
  }
}
