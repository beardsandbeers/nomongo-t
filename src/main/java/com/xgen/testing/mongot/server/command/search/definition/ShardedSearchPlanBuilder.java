package com.xgen.testing.mongot.server.command.search.definition;

import com.xgen.mongot.index.query.aggregation.ShardMergeKey;
import com.xgen.mongot.server.command.search.definition.PlanShardedSearchCommandResponseDefinition;
import com.xgen.mongot.util.Check;
import java.util.List;
import java.util.Optional;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonString;

public abstract class ShardedSearchPlanBuilder {
  protected Optional<String> countType = Optional.empty();

  protected BsonDocument sortSpec =
      PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan.DEFAULT_SORT_SPEC;

  public ShardedSearchPlanBuilder countType(String countType) {
    this.countType = Optional.of(countType);
    return this;
  }

  public ShardedSearchPlanBuilder sortSpec(BsonDocument sortSpec) {
    this.sortSpec = sortSpec;
    return this;
  }

  public abstract PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan build();

  public static OperatorMetaPipelineBuilder operator() {
    return new OperatorMetaPipelineBuilder();
  }

  public static CollectorMetaPipelineBuilder collector() {
    return new CollectorMetaPipelineBuilder();
  }

  public static class OperatorMetaPipelineBuilder extends ShardedSearchPlanBuilder {

    @Override
    public PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan build() {
      Check.isPresent(this.countType, "countType");

      List<BsonDocument> metaPipeline =
          List.of(
              new BsonDocument(
                  "$group",
                  new BsonDocument()
                      .append(
                          "_id",
                          new BsonDocument()
                              .append("type", new BsonString("$type"))
                              .append("tag", new BsonString("$tag"))
                              .append("bucket", new BsonString("$bucket")))
                      .append("value", new BsonDocument("$sum", new BsonString("$count")))),
              new BsonDocument(
                  "$facet",
                  new BsonDocument(
                      "count",
                      new BsonArray(
                          List.of(
                              new BsonDocument(
                                  "$match",
                                  new BsonDocument(
                                      "_id.type",
                                      new BsonDocument("$eq", new BsonString("count")))))))),
              new BsonDocument(
                  "$replaceWith",
                  new BsonDocument()
                      .append(
                          "count",
                          new BsonDocument(
                              this.countType.get(),
                              new BsonDocument("$first", new BsonString("$count.value"))))));

      return new PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan(
          metaPipeline, this.sortSpec);
    }
  }

  public static class CollectorMetaPipelineBuilder extends ShardedSearchPlanBuilder {

    private Optional<List<BsonDocument>> facetDocs = Optional.empty();
    private Optional<BsonDocument> bucketDoc = Optional.empty();

    public CollectorMetaPipelineBuilder facetDocs(List<BsonDocument> facetDocs) {
      this.facetDocs = Optional.of(facetDocs);
      return this;
    }

    public CollectorMetaPipelineBuilder bucketDoc(BsonDocument bucketDoc) {
      this.bucketDoc = Optional.of(bucketDoc);
      return this;
    }

    @Override
    public PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan build() {
      Check.isPresent(this.countType, "countType");
      Check.isPresent(this.facetDocs, "facetDocs");
      Check.isPresent(this.bucketDoc, "bucketDoc");

      BsonDocument facetStageDoc =
          new BsonDocument(
              "count",
              new BsonArray(
                  List.of(
                      new BsonDocument(
                          "$match",
                          new BsonDocument(
                              "_id.type", new BsonDocument("$eq", new BsonString("count")))))));

      var publicFields = new BsonArray();
      for (var definition : this.facetDocs.orElseThrow()) {
        String name = definition.getFirstKey();
        String slot = "f" + publicFields.size();
        facetStageDoc.put(slot, definition.getArray(name));
        var value = this.bucketDoc.orElseThrow().getDocument(name).clone();
        value.getDocument("buckets").getDocument("$map").put("input", new BsonString("$" + slot));
        publicFields.add(
            new BsonDocument("k", new BsonDocument("$literal", new BsonString(name)))
                .append("v", value));
      }

      List<BsonDocument> metaPipeline =
          List.of(
              new BsonDocument(
                  "$group",
                  new BsonDocument()
                      .append(
                          "_id",
                          new BsonDocument()
                              .append("type", new BsonString("$type"))
                              .append(
                                  "tag",
                                  BsonDocument.parse(
                                      "{$arrayToObject:[[{k:{$ifNull:['$tag','']},v:true}]]}"))
                              .append("bucket", ShardMergeKey.encode(new BsonString("$bucket"))))
                      .append("value", new BsonDocument("$sum", new BsonString("$count")))),
              new BsonDocument("$facet", facetStageDoc),
              new BsonDocument(
                  "$replaceWith",
                  new BsonDocument()
                      .append(
                          "count",
                          new BsonDocument(
                              this.countType.get(),
                              new BsonDocument("$first", new BsonString("$count.value"))))
                      .append(
                          "facet",
                          new BsonDocument(
                              "$arrayToObject", new BsonArray(List.of(publicFields))))));

      return new PlanShardedSearchCommandResponseDefinition.ShardedSearchPlan(
          metaPipeline, this.sortSpec);
    }
  }
}
