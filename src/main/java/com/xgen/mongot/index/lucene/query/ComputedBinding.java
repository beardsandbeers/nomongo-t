package com.xgen.mongot.index.lucene.query;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.MapMaker;
import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.definition.SearchFieldDefinitionResolver;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.lucene.explain.information.SearchExplainInformationBuilder;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.explain.tracing.FeatureExplainer;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.sort.ComputedSort;
import com.xgen.mongot.index.lucene.query.sort.comparator.ScopeFilters;
import com.xgen.mongot.index.lucene.query.sort.mixed.SortUtil;
import com.xgen.mongot.index.lucene.query.util.BooleanComposer;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.operators.CompoundOperator;
import com.xgen.mongot.index.query.operators.EmbeddedDocumentOperator;
import com.xgen.mongot.index.query.operators.HasAncestorOperator;
import com.xgen.mongot.index.query.operators.HasRootOperator;
import com.xgen.mongot.index.query.operators.JoinOperator;
import com.xgen.mongot.index.query.operators.KnnBetaOperator;
import com.xgen.mongot.index.query.operators.MaterializedJoinOperator;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.query.operators.QueryStringOperator;
import com.xgen.mongot.index.query.operators.RangeOperator;
import com.xgen.mongot.index.query.operators.SpanOperator;
import com.xgen.mongot.index.query.operators.VectorSearchOperator;
import com.xgen.mongot.index.query.sort.SortSelector;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.QueryCancellation;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.function.Predicate;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.util.BytesRef;
import org.bson.BsonBinary;
import org.bson.BsonBinaryReader;
import org.bson.BsonDbPointer;
import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.BsonJavaScript;
import org.bson.BsonJavaScriptWithScope;
import org.bson.BsonRegularExpression;
import org.bson.BsonString;
import org.bson.BsonSymbol;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.bson.RawBsonDocument;
import org.bson.codecs.DecoderContext;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.Nullable;

/** Bound to one request and mapping. No virtual field is installed in shared reader state. */
public final class ComputedBinding {
  private static final String SOURCE = FieldName.StaticField.STORED_SOURCE.getLuceneFieldName();
  private static final String ID = FieldName.MetaField.ID.getLuceneFieldName();
  private static final Set<String> STORED = Set.of(SOURCE);
  private static final Set<String> ID_ONLY = Set.of(ID);
  private final boolean collection;
  private final ComputedFields expressions;
  private final boolean prune;
  private final boolean memoize;
  private final @Nullable Stats stats;

  // Buckets, clauses and sort keys on the same worker can share the decoder. Only
  // active value accessors keep its slot alive. The registry holds weak references to
  // both workers and slots.
  private final ConcurrentMap<Thread, WorkerStoredFields> workers =
      new MapMaker().weakKeys().weakValues().makeMap();

  private static final class WorkerStoredFields {
    private final WeakReference<Thread> owner;
    private @Nullable LeafReader lastLeaf;
    private @Nullable StoredFields fields;

    WorkerStoredFields(Thread owner) {
      this.owner = new WeakReference<>(owner);
    }

    StoredFields open(LeafReader leaf) throws IOException {
      if (this.fields == null || this.lastLeaf != leaf) {
        this.fields = leaf.storedFields();
        this.lastLeaf = leaf;
      }
      return this.fields;
    }
  }

  static final class Stats implements FeatureExplainer {
    final LongAdder candidates = new LongAdder();
    final LongAdder reads = new LongAdder();
    final LongAdder evaluations = new LongAdder();
    final LongAdder hits = new LongAdder();
    final LongAdder admissions = new LongAdder();
    final LongAdder skipped = new LongAdder();
    final LongAdder rewrites = new LongAdder();

    @Override
    public void emitExplanation(
        Explain.Verbosity verbosity, SearchExplainInformationBuilder builder) {
      builder.computedFieldStats(
          new BsonDocument("candidates", new BsonInt64(this.candidates.sum()))
              .append("storedReads", new BsonInt64(this.reads.sum()))
              .append("evaluations", new BsonInt64(this.evaluations.sum()))
              .append("cacheHits", new BsonInt64(this.hits.sum()))
              .append("cacheAdmissions", new BsonInt64(this.admissions.sum()))
              .append("skippedLeaves", new BsonInt64(this.skipped.sum()))
              .append("exactRewrites", new BsonInt64(this.rewrites.sum())));
    }
  }

  private final Map<String, Optional<FieldPath>> owners;
  private final Map<String, List<String>> paths;

  public ComputedBinding(
      ComputedFields expressions, SearchIndexDefinition index, boolean prune, boolean memoize)
      throws InvalidQueryException {
    this(
        expressions,
        index,
        prune,
        memoize,
        Explain.getQueryInfo()
            .filter(info -> info.getVerbosity() != Explain.Verbosity.QUERY_PLANNER)
            .map(info -> info.getFeatureExplainer(Stats.class, Stats::new))
            .orElse(null));
  }

  ComputedBinding(
      ComputedFields expressions,
      SearchIndexDefinition index,
      boolean prune,
      boolean memoize,
      @Nullable Stats stats)
      throws InvalidQueryException {
    this.stats = stats;
    this.expressions = expressions;
    this.collection = index.getView().isEmpty();
    this.prune = prune;
    this.memoize = memoize;
    var scopes = new HashMap<String, Optional<FieldPath>>();
    var paths = new HashMap<String, List<String>>();
    for (String name : expressions.names()) {
      var scope = ComputedFields.owner(name, index);
      scopes.put(name, scope);
      var stored =
          scope
              .map(
                  p ->
                      index
                          .embeddedScopes(p.toString())
                          .getFirst()
                          .mapping()
                          .storedSourceDefinition())
              .orElse(Optional.of(index.getStoredSource()));
      var leaf = FieldPath.parse(name);
      for (var prefix : leaf.getPathHierarchy()) {
        var physical =
            SearchFieldDefinitionResolver.getExplicitFieldDefinitions(index, prefix, scope);
        if (physical.isEmpty()) {
          continue;
        }
        boolean container =
            physical.stream()
                .anyMatch(
                    field ->
                        field.documentFieldDefinition().isPresent()
                            || field.embeddedDocumentsFieldDefinition().isPresent());
        InvalidQueryException.validate(
            prefix.equals(leaf) != container,
            "Computed field conflicts with mapping at %s",
            prefix);
      }
      for (String input : expressions.inputs(name)) {
        InvalidQueryException.validate(
            scope.equals(ComputedFields.owner(input, index)),
            "Computed field %s cannot read %s across document scopes",
            name,
            input);
        if (expressions.names().contains(input)) {
          continue;
        }
        String relative = scope.map(p -> input.substring(p.toString().length() + 1)).orElse(input);
        InvalidQueryException.validate(
            stored.isPresent() && stored.get().isStored(FieldPath.parse(relative)),
            "Input %s of computed field %s must be in storedSource",
            input,
            name);
        paths.put(input, List.of(relative.split("\\.", -1)));
      }
    }
    this.owners = Map.copyOf(scopes);
    this.paths = Map.copyOf(paths);
  }

  Set<String> names() {
    return this.expressions.names();
  }

  boolean contains(FieldPath path, Optional<FieldPath> scope) throws InvalidQueryException {
    for (var prefix : path.getPathHierarchy()) {
      if (scope.equals(this.owners.get(prefix.toString()))) {
        InvalidQueryException.validate(
            prefix.equals(path), "Cannot traverse computed scalar %s", prefix);
        return true;
      }
    }
    return false;
  }

  public boolean hides(FieldPath path, Optional<FieldPath> scope) {
    return SearchFieldDefinitionResolver.canonicalQueryPath(path).getPathHierarchy().stream()
        .anyMatch(prefix -> scope.equals(this.owners.get(prefix.toString())));
  }

  public void requirePhysical(FieldPath path, Optional<FieldPath> scope)
      throws InvalidQueryException {
    InvalidQueryException.validate(
        !contains(path, scope), "Unsupported consumer for computed field %s", path);
  }

  /** For consumers that only know physical fields, validate their inputs before planning. */
  public void validatePhysicalOperator(Operator operator, Optional<FieldPath> owner)
      throws InvalidQueryException {
    for (var path : operator.score().getChildPaths()) {
      requirePhysical(path, owner);
    }
    switch (operator) {
      case CompoundOperator compound -> {
        for (var child : compound.getOperators().toList()) {
          validatePhysicalOperator(child, owner);
        }
        return;
      }
      case EmbeddedDocumentOperator embedded -> {
        validatePhysicalOperator(embedded.operator(), Optional.of(embedded.path()));
        return;
      }
      case HasRootOperator root -> {
        validatePhysicalOperator(root.operator(), Optional.empty());
        return;
      }
      case HasAncestorOperator ancestor -> {
        validatePhysicalOperator(ancestor.operator(), Optional.of(ancestor.ancestorPath()));
        return;
      }
      case RangeOperator range -> {
        for (var path : range.paths()) {
          requirePhysical(path, owner);
        }
        RangeQueryFactory.validateNumericOrder(range.bounds(), false);
        return;
      }
      case MaterializedJoinOperator join -> {
        requirePhysical(join.join().localField(), owner);
        return;
      }
      case JoinOperator join -> {
        requirePhysical(join.localField(), owner);
        return;
      }
      case SpanOperator span -> {
        for (var path : span.getPaths()) {
          requirePhysical(path.getBaseFieldPath(), owner);
        }
        return;
      }
      case QueryStringOperator query -> {
        requirePhysical(FieldPath.parse(query.defaultPath()), owner);
        return;
      }
      case VectorSearchOperator vector -> {
        requirePhysical(vector.criteria().path(), owner);
        return;
      }
      case KnnBetaOperator knn -> {
        for (var path : knn.paths()) {
          requirePhysical(path, owner);
        }
        if (knn.filter().isPresent()) {
          validatePhysicalOperator(knn.filter().get(), owner);
        }
        return;
      }
      default -> {}
    }
    var body = operator.operatorToBson();
    if (body.isDocument() && body.asDocument().containsKey("path")) {
      validatePhysicalPath(body.asDocument().get("path"), owner);
    }
  }

  public void validatePhysicalPath(BsonValue path, Optional<FieldPath> owner)
      throws InvalidQueryException {
    if (path.isArray()) {
      for (var part : path.asArray()) {
        validatePhysicalPath(part, owner);
      }
    } else if (path.isString()) {
      InvalidQueryException.validate(
          !contains(FieldPath.parse(path.asString().getValue()), owner),
          "Unsupported consumer for computed field %s",
          path.asString().getValue());
    } else if (path.isDocument() && path.asDocument().containsKey("value")) {
      validatePhysicalPath(path.asDocument().get("value"), owner);
    } else if (!(path.isDocument() && path.asDocument().containsKey("wildcard"))) {
      throw new InvalidQueryException("Unsupported path expansion with computed fields");
    }
  }

  interface Values {
    BsonValue get(int doc) throws IOException;
  }

  /** Lossless date view for Lucene consumers. Each view belongs to one scorer on one leaf. */
  static NumericDocValues dateValues(Values values, int maxDoc) {
    return new NumericDocValues() {
      private int doc = -1;
      private long value;

      @Override
      public boolean advanceExact(int target) throws IOException {
        this.doc = target;
        var current = values.get(target);
        if (!current.isDateTime()) {
          return false;
        }
        this.value = current.asDateTime().getValue();
        return true;
      }

      @Override
      public long longValue() {
        return this.value;
      }

      @Override
      public int docID() {
        return this.doc;
      }

      @Override
      public int nextDoc() throws IOException {
        return advance(this.doc + 1);
      }

      @Override
      public int advance(int target) throws IOException {
        for (int id = target; id < maxDoc; id++) {
          if (advanceExact(id)) {
            return id;
          }
        }
        this.doc = NO_MORE_DOCS;
        return this.doc;
      }

      @Override
      public long cost() {
        return maxDoc;
      }
    };
  }

  void validateType(FieldPath path, BsonValue operand) throws InvalidQueryException {
    var kind = this.expressions.kind(path.toString());
    boolean compatible =
        operand.isNull()
            || switch (kind) {
              case BOOLEAN -> operand.isBoolean();
              case DATE -> operand.isDateTime();
              case NUMBER -> operand.isNumber();
              case UNKNOWN, NULLISH -> true;
            };
    InvalidQueryException.validate(
        compatible, "Computed field %s has incompatible type %s", path, kind);
  }

  void validateSort(FieldPath path) throws InvalidQueryException {
    InvalidQueryException.validate(
        this.expressions.kind(path.toString()) != ComputedFields.Kind.BOOLEAN,
        "Expected numeric or date computed sort key at %s",
        path);
  }

  int cost(String name) {
    return this.expressions.cost(name);
  }

  private BsonValue evaluate(String name, Function<String, BsonValue> read) {
    if (this.stats != null) {
      this.stats.evaluations.increment();
    }
    return this.expressions.evaluate(name, read);
  }

  void recordRewrite(boolean skippedLeaf) {
    if (this.stats != null) {
      this.stats.rewrites.increment();
      if (skippedLeaf) {
        this.stats.skipped.increment();
      }
    }
  }

  /** No physical source access is permitted when proving a request-wide constant. */
  Optional<BsonValue> folded(String name, boolean missingSource) {
    if (!this.prune) {
      return Optional.empty();
    }
    try {
      return Optional.of(
          this.expressions.evaluate(
              name,
              input -> {
                if (missingSource) {
                  return ComputedFields.MISSING;
                }
                throw NeedsSource.INSTANCE;
              }));
    } catch (NeedsSource | ComputedFields.EvaluationException deferred) {
      return Optional.empty();
    }
  }

  private static final class NeedsSource extends RuntimeException {
    static final NeedsSource INSTANCE = new NeedsSource();

    private NeedsSource() {
      super(null, null, false, false);
    }
  }

  boolean hasNoSource(LeafReaderContext leaf) {
    return this.prune && leaf.reader().getFieldInfos().fieldInfo(SOURCE) == null;
  }

  // Collection ingestion stores its original _id verbatim in both this term and a stored field.
  // A view's metadata id can differ from its projected _id. Child docs carry the parent id.
  private boolean usesCollectionId(String name) {
    return this.collection
        && this.owners.get(name).isEmpty()
        && this.expressions.inputs(name).equals(Set.of("_id"));
  }

  private static BsonValue encodedId(BytesRef bytes) {
    var raw = new RawBsonDocument(bytes.bytes, bytes.offset, bytes.length);
    try (var reader = new BsonBinaryReader(raw.getByteBuffer().asNIO().slice())) {
      reader.readStartDocument();
      if (reader.readBsonType() != BsonType.END_OF_DOCUMENT && reader.readName().equals("_id")) {
        return switch (reader.getCurrentBsonType()) {
          case INT32, INT64, DOUBLE, DECIMAL128, DATE_TIME ->
              BsonUtils.BSON_VALUE_CODEC.decode(reader, DECODE_CONTEXT);
          default -> ComputedFields.MISSING;
        };
      }
      return ComputedFields.MISSING;
    }
  }

  /**
   * Exact leaf-local rewrite over the lossless id dictionary. No type or ordinal crosses leaves.
   */
  Optional<Query> dictionaryFilter(
      String name, LeafReaderContext leaf, Predicate<BsonValue> predicate) throws IOException {
    if (!this.prune || hasNoSource(leaf) || !usesCollectionId(name)) {
      return Optional.empty();
    }
    var terms = leaf.reader().terms(ID);
    if (terms == null
        || terms.size() < 0
        || terms.size() > 64
        || terms.getDocCount() != leaf.reader().maxDoc()) {
      return Optional.empty();
    }
    var matching = new ArrayList<BytesRef>();
    var iterator = terms.iterator();
    for (var term = iterator.next(); term != null; term = iterator.next()) {
      var id = encodedId(term);
      if (!id.isNumber() && !id.isDateTime()) {
        return Optional.empty();
      }
      try {
        if (predicate.test(evaluate(name, input -> id))) {
          matching.add(BytesRef.deepCopyOf(term));
        }
      } catch (ComputedFields.EvaluationException deferred) {
        // This term may belong only to a deleted, excluded or out-of-scope document.
        return Optional.empty();
      }
    }
    if (matching.isEmpty()) {
      return Optional.of(new MatchNoDocsQuery("no matching computed id"));
    }
    if (matching.size() == terms.size()) {
      return Optional.of(new MatchAllDocsQuery());
    }
    return Optional.of(new TermInSetQuery(ID, matching));
  }

  Values values(String name, LeafReaderContext leaf) throws IOException {
    var constant = folded(name, hasNoSource(leaf));
    if (constant.isPresent()) {
      return doc -> constant.get();
    }
    boolean readId =
        usesCollectionId(name) && leaf.reader().getFieldInfos().fieldInfo(SOURCE) != null;
    var input = this.memoize ? this.expressions.cacheInput(name) : Optional.<String>empty();
    return new Values() {
      private int last = -1;
      private BsonValue value = ComputedFields.MISSING;
      private @Nullable ComputedFields.MemoTable cache =
          input.isPresent() ? expressions.new MemoTable() : null;
      private boolean readsInput;
      private int misses;

      private @Nullable WorkerStoredFields worker;
      private int currentDoc;
      private @Nullable BsonDocument currentSource;

      private BsonValue loadInput(String ref) {
        try {
          if (this.currentSource == null) {
            var thread = Thread.currentThread();
            if (this.worker == null || !this.worker.owner.refersTo(thread)) {
              this.worker = workers.computeIfAbsent(thread, WorkerStoredFields::new);
            }
            var fields = this.worker.open(leaf.reader());
            if (readId) {
              if (stats != null) stats.reads.increment();
              var bytes = fields.document(this.currentDoc, ID_ONLY).getBinaryValue(ID);
              if (bytes != null) {
                var id = encodedId(bytes);
                if (id.isNumber() || id.isDateTime()) {
                  return id;
                }
              }
            }
            if (stats != null) stats.reads.increment();
            var bytes = fields.document(this.currentDoc, STORED).getBinaryValue(SOURCE);
            this.currentSource =
                bytes == null
                    ? new BsonDocument()
                    : new RawBsonDocument(bytes.bytes, bytes.offset, bytes.length);
          }
          return read(this.currentSource, paths.get(ref));
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }

      private BsonValue evaluate() {
        if (this.cache == null) {
          return ComputedBinding.this.evaluate(name, this::loadInput);
        }
        String dependency = input.orElseThrow();
        // Learn whether the only input is reached from actual evaluation. Until the first
        // read, control flow depends solely on constants, identically for every document.
        if (!this.readsInput) {
          return ComputedBinding.this.evaluate(
              name,
              ref -> {
                this.readsInput = true;
                return loadInput(ref);
              });
        }
        BsonValue key;
        try {
          key = loadInput(dependency);
        } catch (IllegalArgumentException | ArithmeticException e) {
          throw ComputedFields.evaluationError(name, e);
        }
        if (!(key.isNumber()
            || key.isDateTime()
            || key.isBoolean()
            || key.isNull()
            || key == ComputedFields.MISSING)) {
          return ComputedBinding.this.evaluate(name, ref -> key);
        }
        // Preserve the payload of a passthrough NaN. BSON double equality canonicalizes NaNs.
        if (key.isDouble() && Double.isNaN(key.asDouble().getValue())) {
          return ComputedBinding.this.evaluate(name, ref -> key);
        }
        var hit = this.cache.get(key);
        if (hit != null) {
          if (stats != null) {
            stats.hits.increment();
          }
          return hit;
        }
        var result = ComputedBinding.this.evaluate(name, ref -> key);
        // Keep only fixed-size scalars. A full table still serves earlier keys.
        if (this.cache.admit(key, result)) {
          if (stats != null) {
            stats.admissions.increment();
          }
        }
        ++this.misses;
        if (this.probes >= 1024 && this.misses * 1.0 / this.probes > 0.97) {
          this.cache.discard();
          this.cache = null;
        }
        return result;
      }

      private int probes;

      @Override
      public BsonValue get(int doc) throws IOException {
        if (doc != this.last) {
          if ((this.probes++ & 255) == 0) {
            QueryCancellation.check();
          }
          if (stats != null) {
            stats.candidates.increment();
          }
          this.currentDoc = doc;
          try {
            this.value = evaluate();
          } catch (UncheckedIOException e) {
            throw e.getCause();
          } finally {
            this.currentSource = null;
          }
          this.last = doc;
        }
        return this.value;
      }
    };
  }

  public ComputedSort sort(FieldPath field, UserFieldSortOptions options)
      throws InvalidQueryException {
    validateSort(field);
    return new ComputedSort(field.toString(), options, leaf -> values(field.toString(), leaf)::get);
  }

  ComputedSort scopedSort(
      FieldPath field,
      UserFieldSortOptions options,
      FieldPath owner,
      Query predicate,
      IndexReader reader)
      throws IOException {
    var scope = scopedChildren(owner, predicate, reader);
    return new ComputedSort(
        field.toString(),
        options,
        leaf -> {
          var boundaries = scope.parents().getBitSet(leaf);
          var children = scope.source().open(leaf);
          if (boundaries == null || children == null) {
            return doc -> ComputedFields.MISSING;
          }
          var values = values(field.toString(), leaf);
          return new ComputedSort.Values() {
            private int last = -1;
            private BsonValue lastValue = ComputedFields.MISSING;

            @Override
            public BsonValue get(int parent) throws IOException {
              if (parent == this.last) {
                return this.lastValue;
              }
              int start = parent == 0 ? 0 : boundaries.prevSetBit(parent - 1) + 1;
              @Var BsonValue result = ComputedFields.MISSING;
              for (int doc = children.next(start, parent);
                  doc < parent;
                  doc = children.next(doc + 1, parent)) {
                var value = values.get(doc);
                if (value == ComputedFields.MISSING) {
                  continue;
                }
                if (!value.isNull() && !value.isNumber() && !value.isDateTime()) {
                  throw new ComputedFields.EvaluationException(
                      "Expected numeric or date computed sort key at " + field);
                }
                if (result == ComputedFields.MISSING) {
                  result = value;
                  continue;
                }
                int order =
                    SortUtil.mqlMixedCompare(value, result, options.nullEmptySortPosition(), true);
                if (options.selector() == SortSelector.MIN ? order < 0 : order > 0) {
                  result = value;
                }
              }
              this.last = parent;
              this.lastValue = result;
              return result;
            }
          };
        });
  }

  static ScopeFilters scopedChildren(FieldPath owner, Query predicate, IndexReader reader)
      throws IOException {
    var searcher = new IndexSearcher(reader);
    var query =
        BooleanComposer.filter(
            predicate, EmbeddedDocumentQueryFactory.parentFilter(Optional.of(owner)));
    var weight = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1f);
    return ScopeFilters.withinBlocks(HasRootQueryFactory.ROOT_BIT_SET_PRODUCER, weight);
  }

  private static final DecoderContext DECODE_CONTEXT = DecoderContext.builder().build();

  private static ComputedFields.EvaluationException arrayOperand(List<String> segments) {
    return new ComputedFields.EvaluationException(
        "Computed fields require a scalar at " + String.join(".", segments));
  }

  // Opaque operands can be absorbed by null arithmetic, or rejected by type. Neither
  // operation observes the payload. Arrays are checked separately at every path segment.
  private static final Map<BsonType, BsonValue> OPAQUE =
      Map.of(
          BsonType.BINARY, new BsonBinary(new byte[0]),
          BsonType.DOCUMENT, new BsonDocument(),
          BsonType.STRING, new BsonString(""),
          BsonType.REGULAR_EXPRESSION, new BsonRegularExpression(""),
          BsonType.JAVASCRIPT, new BsonJavaScript(""),
          BsonType.JAVASCRIPT_WITH_SCOPE, new BsonJavaScriptWithScope("", new BsonDocument()),
          BsonType.SYMBOL, new BsonSymbol(""),
          BsonType.DB_POINTER, new BsonDbPointer("", new ObjectId(new byte[12])));

  @VisibleForTesting
  static BsonValue read(BsonDocument source, List<String> segments) {
    if (source instanceof RawBsonDocument raw) {
      try (var reader = new BsonBinaryReader(raw.getByteBuffer().asNIO().slice())) {
        for (int i = 0; i < segments.size(); i++) {
          reader.readStartDocument();
          while (true) {
            var type = reader.readBsonType();
            if (type == BsonType.END_OF_DOCUMENT) {
              return ComputedFields.MISSING;
            }
            if (!reader.readName().equals(segments.get(i))) {
              reader.skipValue();
              continue;
            }
            if (type == BsonType.ARRAY) {
              throw arrayOperand(segments);
            }
            if (i == segments.size() - 1) {
              var opaque = OPAQUE.get(type);
              return opaque == null
                  ? BsonUtils.BSON_VALUE_CODEC.decode(reader, DECODE_CONTEXT)
                  : opaque;
            }
            if (type != BsonType.DOCUMENT) {
              return ComputedFields.MISSING;
            }
            break;
          }
        }
      }
    }
    @Var BsonValue v = source;
    for (String key : segments) {
      if (!v.isDocument()) {
        return ComputedFields.MISSING;
      }
      v = v.asDocument().get(key, ComputedFields.MISSING);
      if (v.isArray()) {
        throw arrayOperand(segments);
      }
    }
    return v;
  }
}
