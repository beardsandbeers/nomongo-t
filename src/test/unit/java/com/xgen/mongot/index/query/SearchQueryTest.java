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
