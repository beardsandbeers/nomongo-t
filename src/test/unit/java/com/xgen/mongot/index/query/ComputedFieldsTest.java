package com.xgen.mongot.index.query;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.RawBsonDocument;
import org.junit.Test;

public class ComputedFieldsTest {
  @Test
  public void kind_nullSum_reportsNullishResult() throws Exception {
    var fields = ComputedFields.parse(BsonDocument.parse("{a:null,b:true,v:{$add:['$a','$b']}}"));
    assertThat(
            fields
                .evaluate(
                    "v",
                    ref -> {
                      throw new AssertionError(ref);
                    })
                .isNull())
        .isTrue();
    assertThat(fields.kind("v")).isEqualTo(ComputedFields.Kind.NULLISH);
  }

  @Test
  public void concurrentMemoTablesStayBoundedAndEvictedOwnersCanReturn() throws Exception {
    var fields = ComputedFields.parse(BsonDocument.parse("{v:1}"));
    var tables = IntStream.range(0, 8).mapToObj(i -> fields.new MemoTable()).toList();
    try (var pool = Executors.newFixedThreadPool(4)) {
      var jobs =
          tables.stream()
              .<Callable<Void>>map(
                  table ->
                      () -> {
                        for (int i = 0; i < 1024; i++) {
                          var key = new BsonInt32(i);
                          table.admit(key, key);
                        }
                        return null;
                      })
              .toList();
      for (var task : pool.invokeAll(jobs)) task.get();
    }
    @Var int entries = 0;
    for (var table : tables) {
      for (int i = 0; i < 1024; i++) {
        if (table.get(new BsonInt32(i)) != null) entries++;
      }
    }
    assertThat(entries).isGreaterThan(0);
    assertThat(entries).isAtMost(4096);
    for (var table : tables) table.discard();
    for (var table : tables) {
      var key = new BsonInt32(42);
      assertThat(table.admit(key, key)).isTrue();
      assertThat(table.get(key)).isEqualTo(key);
    }
  }

  @Test
  public void sharedReferencesAreLazyAndEvaluatedOnce() throws Exception {
    var fields =
        ComputedFields.parse(
            BsonDocument.parse(
                """
                { result: { $add: ["$choice","$choice"] }, choice: {
                  $cond: {if: true, then: {$ifNull: ["$units", 5]}, else: {$divide:[2,0]}}}}
                """));
    var reads = new AtomicInteger();
    var value =
        fields.evaluate(
            "result",
            path -> {
              assertThat(path).isEqualTo("units");
              reads.incrementAndGet();
              return ComputedFields.MISSING;
            });
    assertThat(value).isEqualTo(new BsonInt32(10));
    assertThat(reads.get()).isEqualTo(1);
  }

  @Test
  public void validatesUnselectedBranchesCyclesAndScalarPrefixes() {
    for (var declarations :
        new String[] {
          "{a:{$cond:[true,1,{$divide:[2]}]}}", "{a:'$b', b:'$a'}", "{a:2,'a.b':3}",
          "{a:2,b:'$a.b'}", "{a:'$$NOW'}", "{'_id.next':3}"
        }) {
      assertThrows(
          BsonParseException.class, () -> ComputedFields.parse(BsonDocument.parse(declarations)));
    }
  }

  @Test
  public void duplicateDeclarationsSurviveRawWireParsing() {
    var declarations = new byte[] {19, 0, 0, 0, 16, 'v', 0, 1, 0, 0, 0, 16, 'v', 0, 2, 0, 0, 0, 0};
    assertThrows(
        BsonParseException.class, () -> ComputedFields.parse(new RawBsonDocument(declarations)));
  }

  @Test
  public void fromBson_physicalParentSimilarity_preservesLegacyAcceptance() throws Exception {
    String similar = "{moreLikeThis:{like:{label:'ceramic'}}}";
    var physical =
        BsonDocument.parse(
            "{returnScope:{path:'lots'},returnStoredSource:true,"
                + "hasRoot:{operator:{compound:{should:["
                + similar
                + "]}}}}");
    for (boolean enabled : List.of(false, true)) {
      assertThat(
              SearchQuery.fromBson(
                  physical,
                  QueryOptimizationFlags.DEFAULT_OPTIONS,
                  new SearchQueryParseOptions(true, true, true, enabled)))
          .isNotNull();
    }
    physical.put("computedFields", new BsonDocument());
    assertThat(
            SearchQuery.fromBson(
                physical,
                QueryOptimizationFlags.DEFAULT_OPTIONS,
                new SearchQueryParseOptions(true, true, true, true)))
        .isNotNull();
  }

  @Test
  public void fromBson_inlineParentSimilarity_onlyRestrictsComputedRequests() throws Exception {
    var options = new SearchQueryParseOptions(true, true, true, true);
    String similar = "{moreLikeThis:{like:{label:'ceramic'}}}";
    String parent = "{hasRoot:{operator:{compound:{should:[" + similar + "]}}}}";
    String inline = "{path:'lots',operator:" + parent + "}";
    String facet = "{type:'string',path:'lots.label',embeddedDocument:" + inline + "}";
    for (String request :
        List.of(
            "{exists:{path:'label'},sort:{'lots.qty':{order:1,embeddedDocument:" + inline + "}}}",
            "{facet:{facets:{group:" + facet + "}}}",
            "{returnScope:{path:'lots'},returnStoredSource:true,facet:{operator:"
                + parent
                + ",facets:{group:{type:'string',path:'lots.label'}}}}")) {
      var body = BsonDocument.parse(request);
      assertThat(SearchQuery.fromBson(body, QueryOptimizationFlags.DEFAULT_OPTIONS, options))
          .isNotNull();
      body.put("computedFields", new BsonDocument());
      assertThat(SearchQuery.fromBson(body, QueryOptimizationFlags.DEFAULT_OPTIONS, options))
          .isNotNull();
      body.put("computedFields", BsonDocument.parse("{rank:1}"));
      assertThat(
              assertThrows(
                  BsonParseException.class,
                  () ->
                      SearchQuery.fromBson(body, QueryOptimizationFlags.DEFAULT_OPTIONS, options)))
          .hasMessageThat()
          .contains("moreLikeThis");
    }
    var siblings =
        BsonDocument.parse(
            "{computedFields:{rank:1},compound:{should:["
                + similar
                + ",{embeddedDocument:{path:'lots',operator:{exists:{path:'lots.qty'}}}}]}}");
    assertThat(SearchQuery.fromBson(siblings, QueryOptimizationFlags.DEFAULT_OPTIONS, options))
        .isNotNull();
  }

  @Test
  public void fromBson_similarityInChildScope_rejectsOperator() throws Exception {
    var options = new SearchQueryParseOptions(true, true, true, true);
    String similar = "{moreLikeThis:{like:{label:'ceramic'}}}";
    var root = BsonDocument.parse(similar);
    assertThat(SearchQuery.fromBson(root, QueryOptimizationFlags.DEFAULT_OPTIONS, options))
        .isNotNull();
    String compound = "{compound:{should:[" + similar + "]}}";
    for (String request :
        List.of(
            "{returnScope:{path:'lots'},returnStoredSource:true,compound:{should:["
                + similar
                + "]}}",
            "{returnScope:{path:'lots'},returnStoredSource:true,hasRoot:{operator:"
                + compound
                + "}}",
            "{embeddedDocument:{path:'lots',operator:" + similar + "}}",
            "{facet:{facets:{group:{type:'string',path:'lots.label',embeddedDocument:{path:'lots',operator:"
                + compound
                + "}}}}}")) {
      var failure =
          assertThrows(
              BsonParseException.class,
              () ->
                  SearchQuery.fromBson(
                      BsonDocument.parse(request)
                          .append("computedFields", BsonDocument.parse("{rank:1}")),
                      QueryOptimizationFlags.DEFAULT_OPTIONS,
                      options));
      assertThat(failure.getMessage()).contains("moreLikeThis");
    }
  }

  @Test
  public void fromBson_rawSlice_validatesDuplicatesAndIndexDefault() throws Exception {
    var bytes =
        RawBsonDocument.parse("{computedFields:{v:1,w:2},exists:{path:'v'}}")
            .getByteBuffer()
            .asNIO();
    var padded = new byte[bytes.remaining() + 16];
    int length = bytes.remaining();
    bytes.get(padded, 7, length);
    var raw = new RawBsonDocument(padded, 7, length);
    var options = new SearchQueryParseOptions(false, false, false, true);
    assertThat(
            SearchQuery.fromBson(
                    raw, QueryOptimizationFlags.DEFAULT_OPTIONS, options, Optional.of("catalog"))
                .index())
        .isEqualTo("catalog");
    for (int i = 7; i < 7 + length; i++) {
      if (padded[i] == 'w') {
        padded[i] = 'v';
        break;
      }
    }
    assertThat(
            assertThrows(
                    BsonParseException.class,
                    () ->
                        SearchQuery.fromBson(
                            new RawBsonDocument(padded, 7, length),
                            QueryOptimizationFlags.DEFAULT_OPTIONS,
                            options,
                            Optional.of("catalog")))
                .getMessage())
        .contains("uplicate");
  }

  @Test
  public void gateAndRoundTripApplyToOperatorAndCollector() throws Exception {
    var options = new SearchQueryParseOptions(false, false, false, true);
    for (var op :
        new String[] {
          "range:{path:'v',gte:1}", "facet:{facets:{k:{type:'string',path:'group'}}}"
        }) {
      var request = BsonDocument.parse("{computedFields:{v:{$add:['$units',1]}}," + op + "}");
      assertThrows(
          BsonParseException.class,
          () -> SearchQuery.fromBson(request, QueryOptimizationFlags.DEFAULT_OPTIONS));
      var parsed = SearchQuery.fromBson(request, QueryOptimizationFlags.DEFAULT_OPTIONS, options);
      var copy =
          SearchQuery.fromBson(parsed.toBson(), QueryOptimizationFlags.DEFAULT_OPTIONS, options);
      assertThat(copy.computedFields()).isEqualTo(parsed.computedFields());
    }
  }

  @Test
  public void finalFallbackPreservesMissingAndDateBoundaries() throws Exception {
    var fields =
        ComputedFields.parse(
            BsonDocument.parse(
                """
                {last:{$ifNull:[null,"$units"]},
                 wrap:{$subtract:[{$date:{$numberLong:"9223372036854775807"}},{$date:{$numberLong:"-2"}}]}}
                """));
    assertThat(fields.evaluate("last", ref -> ComputedFields.MISSING))
        .isSameInstanceAs(ComputedFields.MISSING);
    assertThat(fields.evaluate("wrap", ref -> ComputedFields.MISSING))
        .isEqualTo(new BsonInt64(-9223372036854775807L));
  }

  @Test
  public void rejectsAnUnsupportedValueOnlyWhenTheDefinitionIsReached() throws Exception {
    var fields =
        ComputedFields.parse(
            BsonDocument.parse(
                """
                {raw: "$slot", guarded: {$cond: [false, "$raw", 7]}}
                """));
    assertThrows(
        ComputedFields.EvaluationException.class,
        () -> fields.evaluate("raw", ref -> new BsonDocument()));
    assertThat(fields.evaluate("guarded", ref -> new BsonDocument())).isEqualTo(new BsonInt32(7));
  }

  @Test
  public void decimalOperand_isRejectedOnlyWhenRead() throws Exception {
    assertThrows(
        BsonParseException.class,
        () -> ComputedFields.parse(BsonDocument.parse("{v:{$numberDecimal:'1'}}")));
    var fields =
        ComputedFields.parse(
            BsonDocument.parse("{v:{$eq:['$units',1]}, guarded:{$cond:[false,'$v',7]}}"));
    var decimal = BsonDocument.parse("{v:{$numberDecimal:'1'}}").get("v");
    assertThrows(
        ComputedFields.EvaluationException.class, () -> fields.evaluate("v", ref -> decimal));
    assertThat(fields.evaluate("guarded", ref -> decimal)).isEqualTo(new BsonInt32(7));
  }

  @Test
  public void arithmeticRetainsBsonTypesPrecisionAndDateOperandOrder() throws Exception {
    var fields =
        ComputedFields.parse(
            BsonDocument.parse(
                """
                {adjacent:{$add:[{$numberLong:"9007199254740992"},1]},
                 overflow:{$add:[{$numberLong:"9223372036854775807"},1]},
                 reduced:{$subtract:[{$date:{$numberLong:"3"}},{$date:{$numberLong:"1"}}]},
                 rounded:{$add:[{$date:{$numberLong:"0"}},0.6,0.6]},
                 guarded:{$cond:[{$eq:["$units",0]},0,{$divide:[1,"$units"]}]}}
                """));
    var zero = new BsonInt32(0);
    assertThat(fields.evaluate("adjacent", p -> zero)).isEqualTo(new BsonInt64(9007199254740993L));
    assertThat(fields.evaluate("overflow", p -> zero).isDouble()).isTrue();
    assertThat(fields.evaluate("reduced", p -> zero)).isEqualTo(new BsonInt64(2));
    assertThat(fields.evaluate("rounded", p -> zero)).isEqualTo(new BsonDateTime(2));
    assertThat(fields.evaluate("guarded", p -> zero)).isEqualTo(zero);
  }
}
