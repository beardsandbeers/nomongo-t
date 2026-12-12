package com.xgen.mongot.index.query;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.xgen.mongot.util.bson.parser.BsonParseException;
import java.util.List;
import org.bson.BsonDocument;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

@RunWith(Parameterized.class)
public class SearchQueryTest {
  private final String sortField;
  private final QueryOptimizationFlags queryOptimizationFlags;

  public SearchQueryTest(String sortField, boolean omitSearchDocumentResults) {
    this.sortField = sortField;
    this.queryOptimizationFlags = new QueryOptimizationFlags(omitSearchDocumentResults);
  }

  @Parameterized.Parameters(name = "sortField={0}, omitSearchDocumentResults={1}")
  public static List<Object[]> data() {
    return List.of(
        new Object[] {"sort", false},
        new Object[] {"sort", true},
        new Object[] {"sortBetaV1", false},
        new Object[] {"sortBetaV1", true});
  }

  @Test
  public void numericIntervalsUseTheOrderOfTheReferencedField() throws Exception {
    var flags = new SearchQueryParseOptions(false, false, false, true);
    for (String interval : List.of("gte:NaN,lte:0.0", "gte:0.0,lte:-0.0")) {
      var q =
          BsonDocument.parse(
              "{computedFields:{v:'$a'},compound:{filter:[{range:{path:'v'," + interval + "}}]}}");
      assertThat(SearchQuery.fromBson(q, this.queryOptimizationFlags, flags)).isNotNull();
      for (String paths : List.of("'a'", "['a','v']")) {
        var physical =
            BsonDocument.parse(
                "{computedFields:{v:'$a'},range:{path:" + paths + "," + interval + "}}");
        assertThrows(
            BsonParseException.class,
            () -> SearchQuery.fromBson(physical, this.queryOptimizationFlags, flags));
      }
    }
  }

  @Test
  public void invalidIntervalsKeepTheDiagnosticForTheirTarget() {
    var flags = new SearchQueryParseOptions(false, false, false, true);
    for (String path : List.of("'v'", "'physical'", "['v','physical']")) {
      var body =
          BsonDocument.parse("{computedFields:{v:1},range:{path:" + path + ",gt:0.0,lte:-0.0}}");
      var failure =
          assertThrows(
              BsonParseException.class,
              () -> SearchQuery.fromBson(body, this.queryOptimizationFlags, flags));
      assertThat(failure)
          .hasMessageThat()
          .isEqualTo(
              path.equals("'v'")
                  ? "\"range\" bounds must both be inclusive if they are equal"
                  : "\"range\" gt/gte must not be greater than lt/lte");
    }
  }

  @Test
  public void ambiguousDottedRangeRejectsAnIntervalInvalidForBothOrdersWithTheSameDiagnostic() {
    var body =
        BsonDocument.parse("{computedFields:{'items.v':1},range:{path:'items.v',gt:2,lte:2}}");
    var failure =
        assertThrows(
            BsonParseException.class,
            () ->
                SearchQuery.fromBson(
                    body,
                    this.queryOptimizationFlags,
                    new SearchQueryParseOptions(false, false, false, true)));
    assertThat(failure)
        .hasMessageThat()
        .isEqualTo("\"range\" bounds must both be inclusive if they are equal");
  }

  @Test
  public void foreignJoinRangesUseTheForeignFieldsOrdering() throws Exception {
    var flags = new SearchQueryParseOptions(false, false, false, true);
    var join = "{join:{localField:'id',foreignField:'key',operator:{range:{path:'v',%s}}}}";
    for (String fields : List.of("", "computedFields:{v:1},")) {
      var query = "{" + fields + "compound:{filter:[" + join + "]}}";
      assertThat(
              SearchQuery.fromBson(
                  BsonDocument.parse(query.formatted("gt:-0.0,lte:0.0")),
                  this.queryOptimizationFlags,
                  flags))
          .isNotNull();
      var invalid = BsonDocument.parse(query.formatted("gte:NaN,lte:0.0"));
      var failure =
          assertThrows(
              BsonParseException.class,
              () -> SearchQuery.fromBson(invalid, this.queryOptimizationFlags, flags));
      assertThat(failure).hasMessageThat().contains("gt/gte must not be greater");
    }
    // A foreign predicate cannot change the comparison used for a sibling's local field.
    var local =
        BsonDocument.parse(
            "{computedFields:{v:1},compound:{filter:["
                + join.formatted("gte:1,lte:1")
                + ",{range:{path:'v',gt:-0.0,lte:0.0}}]}}");
    assertThat(
            assertThrows(
                BsonParseException.class,
                () -> SearchQuery.fromBson(local, this.queryOptimizationFlags, flags)))
        .hasMessageThat()
        .contains("bounds must both be inclusive");
  }

  @Test
  public void fromBson_aggregationSiblingWithNestedInlineFacet_rejectsScope() {
    var document =
        BsonDocument.parse(
            """
            {facet:{facets:{outer:{type:'string',path:'group',
              facets:{child:{type:'string',path:'items.tag',
                embeddedDocument:{path:'items',operator:{exists:{path:'items.tag'}}}}}},
              other:{type:'string',path:'group',aggregations:{n:{type:'count'}}}}}}
            """);

    var error =
        assertThrows(
            BsonParseException.class,
            () ->
                SearchQuery.fromBson(
                    document,
                    this.queryOptimizationFlags,
                    new SearchQueryParseOptions(false, true)));

    assertThat(error).hasMessageThat().contains("embeddedDocument");
  }

  @Test
  public void fromBson_scopedOperatorSort_rejected() {
    BsonDocument document =
        BsonDocument.parse(
                """
                {"exists": {"path": "variants.price"}}
                """)
            .append(this.sortField, scopedSort());

    BsonParseException exception =
        assertThrows(
            BsonParseException.class,
            () -> SearchQuery.fromBson(document, this.queryOptimizationFlags));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "\""
                + this.sortField
                + ".variants.price.embeddedDocument\" is not currently supported on this cluster");
  }

  @Test
  public void fromBson_scopedCollectorSort_rejected() {
    BsonDocument document =
        BsonDocument.parse(
                """
                {"facet": {"facets": {"categories": {"type": "string", "path": "category"}}}}
                """)
            .append(this.sortField, scopedSort());

    BsonParseException exception =
        assertThrows(
            BsonParseException.class,
            () -> SearchQuery.fromBson(document, this.queryOptimizationFlags));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "\""
                + this.sortField
                + ".variants.price.embeddedDocument\" is not currently supported on this cluster");
  }

  @Test
  public void fromBson_scopedSortWithFlagOn_preservesScope() throws BsonParseException {
    BsonDocument document =
        BsonDocument.parse("{\"exists\": {\"path\": \"variants.price\"}}")
            .append(this.sortField, scopedSort());

    SearchQuery query =
        SearchQuery.fromBson(
            document, this.queryOptimizationFlags, new SearchQueryParseOptions(false, false, true));

    assertThat(
            query
                .toBson()
                .getDocument(this.sortField)
                .getDocument("variants.price")
                .getDocument("embeddedDocument"))
        .isEqualTo(scopedSort().getDocument("variants.price").getDocument("embeddedDocument"));
  }

  @Test
  public void fromBson_scopedSortWithReturnScope_rejected() {
    BsonDocument document =
        BsonDocument.parse(
                """
                {"exists": {"path": "variants.price"}, "returnScope": {"path": "variants"},
                 "returnStoredSource": true}
                """)
            .append(this.sortField, scopedSort());

    BsonParseException exception =
        assertThrows(
            BsonParseException.class,
            () ->
                SearchQuery.fromBson(
                    document,
                    this.queryOptimizationFlags,
                    new SearchQueryParseOptions(false, false, true)));

    assertThat(exception).hasMessageThat().contains("cannot be used with returnScope");
  }

  private static BsonDocument scopedSort() {
    return BsonDocument.parse(
        """
        {
          "_id": 1,
          "variants.price": {
            "order": 1,
            "embeddedDocument": {
              "path": "variants",
              "operator": {"equals": {"path": "variants.inStock", "value": true}}
            }
          }
        }
        """);
  }
}
