package com.xgen.mongot.index.lucene.query;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.featureflag.Feature;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.definition.VectorSimilarity;
import com.xgen.mongot.index.definition.quantization.VectorAutoEmbedQuantization;
import com.xgen.mongot.index.definition.quantization.VectorTypeFieldResolver;
import com.xgen.mongot.index.lucene.explain.information.VectorSearchNumCandidatesSpec;
import com.xgen.mongot.index.lucene.explain.knn.InstrumentableKnnByteVectorQuery;
import com.xgen.mongot.index.lucene.explain.knn.InstrumentableKnnFloatVectorQuery;
import com.xgen.mongot.index.lucene.explain.knn.KnnInstrumentationHelper;
import com.xgen.mongot.index.lucene.explain.knn.VectorSearchExplainer;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.query.context.QueryFactoryContext;
import com.xgen.mongot.index.lucene.query.custom.LeafKnnSearch;
import com.xgen.mongot.index.lucene.query.custom.MongotKnnByteQuery;
import com.xgen.mongot.index.lucene.query.custom.MongotKnnFloatQuery;
import com.xgen.mongot.index.lucene.query.util.MetaIdRetriever;
import com.xgen.mongot.index.lucene.query.util.WrappedToParentBlockJoinQuery;
import com.xgen.mongot.index.lucene.streaming.StreamRouting;
import com.xgen.mongot.index.lucene.streaming.StreamingKnnQuery;
import com.xgen.mongot.index.lucene.util.LuceneDocumentIdEncoder;
import com.xgen.mongot.index.query.AutoEmbedQueryVectorReconciler;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.operators.ApproximateVectorSearchCriteria;
import com.xgen.mongot.index.query.operators.ExactVectorSearchCriteria;
import com.xgen.mongot.index.query.operators.StreamingOptions;
import com.xgen.mongot.index.query.operators.VectorEmbeddedOptions;
import com.xgen.mongot.index.query.operators.VectorSearchCriteria;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.BitVector;
import com.xgen.mongot.util.bson.ByteVector;
import com.xgen.mongot.util.bson.Float16Vector;
import com.xgen.mongot.util.bson.FloatVector;
import com.xgen.mongot.util.bson.Vector;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.search.join.ScoreMode;
import org.bson.BsonValue;
import org.jetbrains.annotations.Nullable;

/**
 * Translates $vectorSearch into a Lucene query. Until we disallow running $vectorSearch against
 * search indexes, this factory is used by both {@link LuceneSearchQueryFactoryDistributor} and
 * {@link LuceneVectorQueryFactoryDistributor}.
 */
class VectorSearchQueryFactory {

  private final QueryFactoryContext factoryContext;
  private final VectorSearchFilterQueryFactory vectorSearchFilterQueryFactory;

  // Not read yet -- threaded in ahead of the dynamic feature flag gate for exact-search off-heap
  // bulk scoring added in CLOUDP-316058, so that follow-up PR doesn't also need this DI plumbing.
  @SuppressWarnings("unused")
  private final DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry;

  VectorSearchQueryFactory(
      QueryFactoryContext factoryContext,
      VectorSearchFilterQueryFactory vectorSearchFilterQueryFactory,
      DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry) {
    this.factoryContext = factoryContext;
    this.vectorSearchFilterQueryFactory = vectorSearchFilterQueryFactory;
    this.dynamicFeatureFlagRegistry = dynamicFeatureFlagRegistry;
  }

  Query fromQuery(VectorSearchCriteria criteria, SingleQueryContext queryContext)
      throws InvalidQueryException, IOException {

    FieldPath path = criteria.path();
    @Var Vector queryVector = Check.isPresent(criteria.queryVector(), "queryVector");

    // Check if this is an embedded vector field
    Optional<FieldPath> embeddedRoot = determineEmbeddedRoot(path, queryContext);

    if (queryContext.computed().isPresent()) {
      queryContext.computed().get().requirePhysical(path, embeddedRoot);
    }

    if (embeddedRoot.isPresent()
        && !this.factoryContext.getFeatureFlags().isEnabled(Feature.NESTED_VECTOR)) {
      throw new InvalidQueryException("Nested vector search is not supported on this cluster");
    }

    // nestedOptions is optional for embedded vector fields; defaults to scoreMode=max
    if (embeddedRoot.isEmpty() && criteria.embeddedOptions().isPresent()) {
      throw new InvalidQueryException(
          String.format(
              "\"nestedOptions\" requires a vector path within the index's nested root, but '%s'"
                  + " is outside it. Specify a path under the index's \"nestedRoot\" field, or"
                  + " remove \"nestedOptions\" to query '%s' as a standard vector field.",
              path, path));
    }

    var mappedField =
        this.factoryContext.resolveVectorField(path, embeddedRoot, queryVector.numDimensions());

    // Reconcile with the indexed embedding encoding; see AutoEmbedQueryVectorReconciler.
    Optional<VectorAutoEmbedQuantization> autoEmbedQuantization =
        this.factoryContext.getAutoEmbedQuantization(path);
    if (autoEmbedQuantization.isPresent()) {
      queryVector =
          AutoEmbedQueryVectorReconciler.reconcile(queryVector, autoEmbedQuantization.get(), path);
    }
    // TODO(CLOUDP-413841): regular type:vector (BYOV) queryVectors are not validated here, so a
    // dtype mismatch (e.g. an int8 query against a float-indexed field) silently returns 0 results
    // instead of a clear error.

    // Create query context with embedded root if this is an embedded vector query
    SingleQueryContext effectiveQueryContext =
        embeddedRoot.isPresent() ? queryContext.withEmbeddedRoot(embeddedRoot.get()) : queryContext;

    // Create filter query (applies at leaf/embedded document level)
    Optional<Query> luceneFilter =
        criteria.filter().isPresent()
            ? Optional.of(
                this.vectorSearchFilterQueryFactory.createLuceneFilter(
                    criteria.filter().get(), effectiveQueryContext))
            : Optional.empty();

    // Create parentFilter query (applies at root/parent document level)
    // Always use a root query context (without embedded root) for parentFilter, regardless of
    // the incoming context. This ensures field names are not embedded-prefixed, which would
    // cause the filter to match nothing when AND'ed with ROOT_DOCUMENTS_QUERY.
    Optional<Query> luceneParentFilter =
        criteria.parentFilter().isPresent()
            ? Optional.of(
                this.vectorSearchFilterQueryFactory.createLuceneFilter(
                    criteria.parentFilter().get(),
                    SingleQueryContext.createQueryRoot(queryContext.getIndexReader())
                        .withTermSelection(queryContext.getTermSelection())
                        .withSynonyms(queryContext.synonyms)
                        .withComputed(queryContext.computed())))
            : Optional.empty();

    VectorSimilarity indexedVectorSimilarity = mappedField.similarity();
    if (indexedVectorSimilarity == VectorSimilarity.COSINE && queryVector.isZeroVector()) {
      throw new InvalidQueryException(
          "Cosine similarity cannot be calculated against a zero vector.");
    }

    if (indexedVectorSimilarity != VectorSimilarity.EUCLIDEAN
        && queryVector.getVectorType() == Vector.VectorType.BIT) {
      throw new InvalidQueryException(
          "Binary vectors can only be used with fields indexed with Euclidean similarity but "
              + "indexed similarity is "
              + indexedVectorSimilarity);
    }

    if (queryVector.getVectorType() == Vector.VectorType.FLOAT16) {
      throw new InvalidQueryException(
          "float16 query vectors are not supported by the Lucene engine");
    }

    if (criteria instanceof ApproximateVectorSearchCriteria approximateCriteria
        && !Explain.isEnabled()
        && approximateCriteria.explainOptions().isPresent()) {
      throw new InvalidQueryException(
          "Query must be run in explain mode, because 'explainOptions' are present.");
    }
    if (mappedField.unbound()) {
      return new MatchNoDocsQuery("No vectors observed at " + path);
    }
    String fieldName =
        getLuceneFieldName(
            path,
            embeddedRoot,
            queryVector.getVectorType(),
            queryContext.getIndexReader(),
            mappedField);

    Query childQuery;
    switch (criteria) {
      case ApproximateVectorSearchCriteria approximateCriteria:

        // Whether the user omitted numCandidates. The explain path reports the resolved value as
        // AUTO; the regular query path ignores this flag.
        boolean isAutoNumCandidates = approximateCriteria.isAutoNumCandidates();

        // Note on numCandidates for embedded vector queries:
        // For embedded vectors, numCandidates limits the number of child documents retrieved.
        // After block-join aggregation, multiple children may collapse into the same parent,
        // potentially returning fewer than `limit` parent documents. This is expected behavior,
        // consistent with how embeddedDocuments works in search indexes. Users can increase
        // numCandidates to improve recall when documents have many embedded vectors.
        //
        // In auto mode (user omitted numCandidates) this resolves to clamp(8 * limit, 100, 10000);
        // otherwise it is the user-supplied value. See ApproximateVectorSearchCriteria.
        int numCandidates = approximateCriteria.resolveNumCandidates();
        int limit = approximateCriteria.limit();
        @Var var streaming = approximateCriteria.streaming();
        var encoding =
            queryVector instanceof FloatVector ? VectorEncoding.FLOAT32 : VectorEncoding.BYTE;
        boolean eligible =
            embeddedRoot.isEmpty()
                && luceneParentFilter.isEmpty()
                && approximateCriteria.explainOptions().isEmpty();
        @Var StreamRouting autoPlan = null;
        @Var LeafKnnSearch leafSearch = null;
        if (streaming.filter(StreamingOptions::automatic).isPresent()) {
          var decision =
              StreamRouting.choose(
                  queryContext.getIndexReader(),
                  fieldName,
                  encoding,
                  luceneFilter.orElse(null),
                  numCandidates,
                  limit,
                  eligible,
                  Explain.getQueryInfo()
                      .map(
                          info ->
                              info.getVerbosity().isGreaterThan(Explain.Verbosity.QUERY_PLANNER))
                      .orElse(false));
          Explain.getQueryInfo()
              .ifPresent(
                  info ->
                      info.getFeatureExplainer(
                              VectorSearchExplainer.class, VectorSearchExplainer::new)
                          .setStreamRouting(decision.describe()));
          autoPlan = decision;
          if (!decision.usesStream()) {
            streaming = Optional.empty();
          }
        }
        if (streaming.isPresent()) {
          if (!eligible) {
            throw new InvalidQueryException(
                "streaming supports root vector fields without parentFilter or tracing options");
          }
          var options = streaming.get();
          if (autoPlan == null) {
            Explain.getQueryInfo()
                .ifPresent(
                    info -> {
                      var explainer =
                          info.getFeatureExplainer(
                              VectorSearchExplainer.class, VectorSearchExplainer::new);
                      if (isAutoNumCandidates) {
                        explainer.setNumCandidates(
                            new VectorSearchNumCandidatesSpec(
                                VectorSearchNumCandidatesSpec.Mode.AUTO, numCandidates));
                      }
                      var plan =
                          StreamingKnnQuery.explainPlan(
                              options,
                              numCandidates,
                              queryContext.getIndexReader(),
                              fieldName,
                              encoding);
                      if (approximateCriteria.isUnboundedStream()) {
                        plan.put("openEnded", org.bson.BsonBoolean.TRUE);
                      }
                      explainer.setStreamStats(plan);
                    });
          }
          var streamQuery =
              switch (queryVector) {
                case FloatVector v ->
                    new StreamingKnnQuery.Floats(
                        fieldName,
                        v.getFloatVector(),
                        numCandidates,
                        luceneFilter.orElse(null),
                        options);
                case ByteVector v ->
                    new StreamingKnnQuery.Bytes(
                        fieldName,
                        v.getByteVector(),
                        numCandidates,
                        luceneFilter.orElse(null),
                        options);
                case BitVector v ->
                    new StreamingKnnQuery.Bytes(
                        fieldName,
                        v.getBitVector(),
                        numCandidates,
                        luceneFilter.orElse(null),
                        options);
                default -> throw new InvalidQueryException("Unsupported streaming vector encoding");
              };
          if (autoPlan == null) {
            childQuery = streamQuery;
            break;
          }
          leafSearch = StreamingKnnQuery.routed(autoPlan, streamQuery);
        }
        ApproximateVectorQueryCreator queryCreator =
            ApproximateVectorQueryCreator.get(
                approximateCriteria,
                fieldName,
                effectiveQueryContext.getIndexReader(),
                this.factoryContext.getFeatureFlags(),
                this.factoryContext.getMetrics(),
                leafSearch);
        childQuery =
            switch (queryVector) {
              case FloatVector floatVector ->
                  queryCreator.query(
                      floatVector,
                      fieldName,
                      numCandidates,
                      limit,
                      luceneFilter,
                      isAutoNumCandidates);
              case ByteVector byteVector ->
                  queryCreator.query(
                      byteVector,
                      fieldName,
                      numCandidates,
                      limit,
                      luceneFilter,
                      isAutoNumCandidates);
              case BitVector bitVector ->
                  queryCreator.query(
                      bitVector,
                      fieldName,
                      numCandidates,
                      limit,
                      luceneFilter,
                      isAutoNumCandidates);
              // float16 query vectors are only supported by the vectorlite engine.
              // This should be unreachable as we catch this condition before we get the lucene
              // field name.
              case Float16Vector unusedFloat16 ->
                  throw new InvalidQueryException(
                      "float16 query vectors are not supported by the Lucene engine");
            };
        break;

      case ExactVectorSearchCriteria unused:
        Query vectorFieldExistsQuery = new FieldExistsQuery(fieldName);
        childQuery =
            new com.xgen.mongot.index.lucene.query.custom.ExactVectorSearchQuery(
                fieldName,
                queryVector,
                indexedVectorSimilarity.getLuceneSimilarityFunction(),
                luceneFilter.isPresent()
                    ? new BooleanQuery.Builder()
                        .add(vectorFieldExistsQuery, BooleanClause.Occur.FILTER)
                        .add(luceneFilter.get(), BooleanClause.Occur.FILTER)
                        .build()
                    : vectorFieldExistsQuery);
        break;
    }

    // If this is an embedded vector query, wrap with ToParentBlockJoinQuery.
    // This relies on the vector indexing path (VectorIndexDocumentWrapper,
    // VectorEmbeddedDocumentBuilder) emitting the required meta fields and Lucene block structure:
    // - Root documents have $meta/embeddedRoot: "T" (via addEmbeddedRootField)
    // - Child documents have $meta/embeddedPath: "<path>" (via addEmbeddedPathField)
    // - Documents are written as Lucene blocks with children preceding the parent
    if (embeddedRoot.isPresent()) {
      ScoreMode scoreMode =
          criteria.embeddedOptions().map(this::getScoreMode).orElse(ScoreMode.Max);
      BitSetProducer parentFilterBitSet = new QueryBitSetProducer(parentFilter());

      Query blockJoinQuery =
          new WrappedToParentBlockJoinQuery(childQuery, parentFilterBitSet, scoreMode);

      // If parentFilter is present, combine it with the block join query using AND
      if (luceneParentFilter.isPresent()) {
        // Ensure parentFilter only matches root documents by combining it with ROOT_DOCUMENTS_QUERY
        // This is necessary because in embedded vector indexes, both parent and child documents
        // are indexed in the same Lucene index, and we need to ensure the parentFilter only
        // applies to root documents (those with $meta/embeddedRoot: "T"), not child documents.
        Query scopedParentFilter =
            new BooleanQuery.Builder()
                .add(EmbeddedDocumentQueryFactory.ROOT_DOCUMENTS_QUERY, BooleanClause.Occur.FILTER)
                .add(luceneParentFilter.get(), BooleanClause.Occur.FILTER)
                .build();

        return new BooleanQuery.Builder()
            .add(blockJoinQuery, BooleanClause.Occur.MUST)
            .add(scopedParentFilter, BooleanClause.Occur.FILTER)
            .build();
      }

      return blockJoinQuery;
    }

    // For non-embedded vectors, if parentFilter is present, combine it with the child query
    if (luceneParentFilter.isPresent()) {
      return new BooleanQuery.Builder()
          .add(childQuery, BooleanClause.Occur.MUST)
          .add(luceneParentFilter.get(), BooleanClause.Occur.FILTER)
          .build();
    }

    return childQuery;
  }

  private interface ApproximateVectorQueryCreator {

    Query query(
        FloatVector vector,
        String field,
        int k,
        int limit,
        Optional<Query> filter,
        boolean isAutoNumCandidates);

    Query query(
        ByteVector vector,
        String field,
        int k,
        int limit,
        Optional<Query> filter,
        boolean isAutoNumCandidates);

    Query query(
        BitVector vector,
        String field,
        int k,
        int limit,
        Optional<Query> filter,
        boolean isAutoNumCandidates);

    static ApproximateVectorQueryCreator get(
        ApproximateVectorSearchCriteria criteria,
        String fieldName,
        IndexReader indexReader,
        FeatureFlags flags,
        IndexMetricsUpdater.QueryingMetricsUpdater metrics,
        @Nullable LeafKnnSearch leafSearch)
        throws IOException {
      if (Explain.getQueryInfo().isPresent()) {
        Optional<ApproximateVectorSearchCriteria.ExplainOptions> explainOptions =
            criteria.explainOptions();

        if (explainOptions.isEmpty()) {
          return new InstrumentableApproximateVectorQueryCreator(
              Explain.getQueryInfo().get(), List.of(), flags, metrics, leafSearch);
        }

        List<VectorSearchExplainer.TracingTarget> targets =
            resolveTraceTargets(explainOptions.get().traceDocuments(), fieldName, indexReader);
        return new InstrumentableApproximateVectorQueryCreator(
            Explain.getQueryInfo().get(), targets, flags, metrics, leafSearch);
      }

      return new RegularApproximateVectorQueryCreator(metrics, flags, leafSearch);
    }

    private static List<VectorSearchExplainer.TracingTarget> resolveTraceTargets(
        List<BsonValue> traceIds, String fieldName, IndexReader indexReader) throws IOException {

      IndexSearcher freshSearcher = new IndexSearcher(indexReader);
      BooleanQuery.Builder idQueryBuilder = new BooleanQuery.Builder();
      for (BsonValue traceId : traceIds) {
        TermQuery idQuery =
            new TermQuery(
                LuceneDocumentIdEncoder.documentIdTerm(
                    LuceneDocumentIdEncoder.encodeDocumentId(traceId)));
        idQueryBuilder.add(new BooleanClause(idQuery, BooleanClause.Occur.SHOULD));
      }

      BooleanQuery.Builder queryBuilder =
          new BooleanQuery.Builder()
              .add(new ConstantScoreQuery(idQueryBuilder.build()), BooleanClause.Occur.MUST)
              .add(
                  new ConstantScoreQuery(new FieldExistsQuery(fieldName)),
                  BooleanClause.Occur.SHOULD);

      MetaIdRetriever metaIdRetriever = MetaIdRetriever.create(indexReader);

      TopDocs res = freshSearcher.search(queryBuilder.build(), traceIds.size());
      List<VectorSearchExplainer.TracingTarget> targets = new ArrayList<>(res.scoreDocs.length);
      for (int i = 0; i < res.scoreDocs.length; i++) {
        int docId = res.scoreDocs[i].doc;
        boolean hasNoVector = res.scoreDocs[i].score < 2;
        VectorSearchExplainer.TracingTarget target =
            new VectorSearchExplainer.TracingTarget(
                metaIdRetriever.getRootMetaId(docId), docId, hasNoVector);
        targets.add(target);
      }
      return targets;
    }

    class RegularApproximateVectorQueryCreator implements ApproximateVectorQueryCreator {

      private final IndexMetricsUpdater.QueryingMetricsUpdater metrics;
      private final FeatureFlags flags;
      private final @Nullable LeafKnnSearch leafSearch;

      private RegularApproximateVectorQueryCreator(
          IndexMetricsUpdater.QueryingMetricsUpdater metrics,
          FeatureFlags flags,
          @Nullable LeafKnnSearch leafSearch) {
        this.leafSearch = leafSearch;
        this.metrics = metrics;
        this.flags = flags;
      }

      // isAutoNumCandidates is only consumed by the explain path (see
      // InstrumentableApproximateVectorQueryCreator); the regular query path uses the query-level
      // resolved k directly.
      @Override
      public Query query(
          FloatVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        float[] target = vector.getFloatVector();
        return new MongotKnnFloatQuery(
            this.metrics, this.flags, field, target, k, filter.orElse(null), this.leafSearch);
      }

      @Override
      public Query query(
          ByteVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        byte[] target = vector.getByteVector();
        return new MongotKnnByteQuery(
            this.metrics, field, target, k, filter.orElse(null), this.leafSearch);
      }

      @Override
      public Query query(
          BitVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        byte[] target = vector.getBitVector();
        return new MongotKnnByteQuery(
            this.metrics, field, target, k, filter.orElse(null), this.leafSearch);
      }
    }

    class InstrumentableApproximateVectorQueryCreator implements ApproximateVectorQueryCreator {

      private final VectorSearchExplainer tracingExplainer;
      private final IndexMetricsUpdater.QueryingMetricsUpdater metrics;
      private final FeatureFlags flags;
      private final @Nullable LeafKnnSearch leafSearch;

      private InstrumentableApproximateVectorQueryCreator(
          Explain.QueryInfo explainQueryInfo,
          List<VectorSearchExplainer.TracingTarget> tracingTargets,
          FeatureFlags flags,
          IndexMetricsUpdater.QueryingMetricsUpdater metrics,
          @Nullable LeafKnnSearch leafSearch) {
        this.leafSearch = leafSearch;
        this.flags = flags;
        this.tracingExplainer =
            explainQueryInfo.getFeatureExplainer(
                VectorSearchExplainer.class, () -> new VectorSearchExplainer(tracingTargets));
        this.metrics = metrics;
      }

      private void setAutoNumCandidatesExplain(int k, boolean isAutoNumCandidates) {
        if (!isAutoNumCandidates) {
          return;
        }
        this.tracingExplainer.setNumCandidates(
            new VectorSearchNumCandidatesSpec(VectorSearchNumCandidatesSpec.Mode.AUTO, k));
      }

      @Override
      public Query query(
          FloatVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        float[] target = vector.getFloatVector();
        boolean filterPresent = filter.isPresent();
        setAutoNumCandidatesExplain(k, isAutoNumCandidates);
        KnnInstrumentationHelper instrumentationHelper =
            new KnnInstrumentationHelper(this.tracingExplainer, field, limit, filterPresent);

        return new InstrumentableKnnFloatVectorQuery(
            this.metrics,
            this.flags,
            instrumentationHelper,
            field,
            target,
            k,
            filter.orElse(null),
            this.leafSearch);
      }

      @Override
      public Query query(
          ByteVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        byte[] target = vector.getByteVector();
        boolean filterPresent = filter.isPresent();
        setAutoNumCandidatesExplain(k, isAutoNumCandidates);
        KnnInstrumentationHelper instrumentationHelper =
            new KnnInstrumentationHelper(this.tracingExplainer, field, limit, filterPresent);

        return new InstrumentableKnnByteVectorQuery(
            this.metrics,
            instrumentationHelper,
            field,
            target,
            k,
            filter.orElse(null),
            this.leafSearch);
      }

      @Override
      public Query query(
          BitVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        byte[] target = vector.getBitVector();
        boolean filterPresent = filter.isPresent();
        setAutoNumCandidatesExplain(k, isAutoNumCandidates);
        KnnInstrumentationHelper instrumentationHelper =
            new KnnInstrumentationHelper(this.tracingExplainer, field, limit, filterPresent);

        return new InstrumentableKnnByteVectorQuery(
            this.metrics,
            instrumentationHelper,
            field,
            target,
            k,
            filter.orElse(null),
            this.leafSearch);
      }
    }
  }

  private String getLuceneFieldName(
      FieldPath fieldPath,
      Optional<FieldPath> embeddedRoot,
      Vector.VectorType vectorType,
      IndexReader reader,
      QueryFactoryContext.VectorField mappedField) {
    var type = VectorTypeFieldResolver.resolveTypeField(mappedField.quantization(), vectorType);
    String ordinary = type.getLuceneFieldName(fieldPath, embeddedRoot);
    var binding = mappedField.binding();
    if (binding.isEmpty()) {
      return ordinary;
    }
    int dimensions = binding.get().dimensions();
    String qualified = type.getInferredVectorFieldName(fieldPath, dimensions);
    if (binding.get().dimensionInFieldName()) {
      return qualified;
    }
    // Physical names are local to a partition. Old checkpoints may use the ordinary name.
    for (var leaf : reader.leaves()) {
      if (leaf.reader().getFieldInfos().fieldInfo(qualified) != null) {
        return qualified;
      }
    }
    for (var leaf : reader.leaves()) {
      var legacy = leaf.reader().getFieldInfos().fieldInfo(ordinary);
      if (legacy != null
          && type.logicalVectorDimensions(legacy.getVectorDimension()) == dimensions) {
        return ordinary;
      }
    }
    return qualified;
  }

  /**
   * Determines the embedded root for a vector field path.
   *
   * <p>A vector field is considered embedded if:
   *
   * <ol>
   *   <li>The query context already has an embedded root, OR
   *   <li>The index has a nestedRoot defined AND the vector field path is a child of that
   *       nestedRoot
   * </ol>
   *
   * <p>Example of an embedded vector field: Given a document structure:
   *
   * <pre>{@code
   * {
   *   "title": "My Document",
   *   "sections": [
   *     { "text": "Introduction", "embedding": [0.1, 0.2, ...] },
   *     { "text": "Conclusion", "embedding": [0.3, 0.4, ...] }
   *   ]
   * }
   * }</pre>
   *
   * <p>With an index definition specifying {@code nestedRoot: "sections"}, the vector field path
   * "sections.embedding" is considered embedded because it resides within the nested array.
   *
   * <p>By design, the index-level {@code nestedRoot} is always used as the embedded root for all
   * vector fields under it, regardless of nesting depth. For example, if {@code nestedRoot} is
   * "sections" and the vector path is "sections.paragraphs.vector", the embedded root is still
   * "sections" (not "sections.paragraphs"). This matches the indexing behavior where all array
   * elements at the nestedRoot level are indexed as separate Lucene documents in a block, and
   * deeper nested structures are flattened within each child document.
   *
   * @param path the vector field path
   * @param queryContext the query context
   * @return Optional containing the embedded root path, or empty if not embedded
   */
  private Optional<FieldPath> determineEmbeddedRoot(
      FieldPath path, SingleQueryContext queryContext) {
    // If already in an embedded context, use that
    if (queryContext.getEmbeddedRoot().isPresent()) {
      return queryContext.getEmbeddedRoot();
    }

    // Check if the index has a nestedRoot defined and the path is a child of it.
    // The nestedRoot is always used as the embedded root - deeper nesting is flattened.
    Optional<FieldPath> nestedRoot = this.factoryContext.getNestedRoot();
    if (nestedRoot.isPresent() && path.isChildOf(nestedRoot.get())) {
      return nestedRoot;
    }

    return Optional.empty();
  }

  /**
   * Converts VectorEmbeddedOptions.ScoreMode to Lucene's ScoreMode.
   *
   * @param embeddedOptions the embedded options containing the score mode
   * @return the corresponding Lucene ScoreMode
   */
  private ScoreMode getScoreMode(VectorEmbeddedOptions embeddedOptions) {
    return switch (embeddedOptions.scoreMode()) {
      case MAX -> ScoreMode.Max;
      case AVG -> ScoreMode.Avg;
    };
  }

  /**
   * Creates a parent filter query for embedded documents.
   *
   * <p>For vector indexes with nested vectors, the parent is always the root document. Vector
   * indexes use a single-level block structure where:
   *
   * <ul>
   *   <li>Each element of the {@code nestedRoot} array becomes a child Lucene document
   *   <li>The MongoDB source document becomes the parent (root) Lucene document
   *   <li>Child documents are joined back to the root document via ToParentBlockJoinQuery
   * </ul>
   *
   * <p>This differs from search indexes which support multi-level embedded document hierarchies.
   * For vector indexes, the {@code nestedRoot} must be set to the array level containing the
   * vectors (e.g., if vectors are at "sections.paragraphs.vector", use {@code nestedRoot:
   * "sections.paragraphs"}).
   *
   * @return a Query that matches root (parent) documents
   */
  private Query parentFilter() {
    // Vector indexes use single-level nesting: child documents always join to root documents.
    // The nestedRoot defines the array level for child documents, and the parent is always root.
    return EmbeddedDocumentQueryFactory.parentFilter(Optional.empty());
  }
}
