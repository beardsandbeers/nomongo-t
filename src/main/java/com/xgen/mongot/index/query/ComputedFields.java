package com.xgen.mongot.index.query;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.UserFacingException;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import org.bson.BsonBinaryReader;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonType;
import org.bson.BsonUndefined;
import org.bson.BsonValue;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.jetbrains.annotations.Nullable;

/**
 * Immutable expressions compiled at the Search request boundary. BSON undefined represents a
 * missing input.
 */
public final class ComputedFields {
  public static final BsonUndefined MISSING = new BsonUndefined();

  /** A test of an indexed token, distinct from a request for the original BSON value. */
  public record TokenMatch(String path, String literal) {}

  private interface Expression {
    BsonValue evaluate(Evaluation read);
  }

  private final Map<String, Evaluator> expressions;
  private final Map<String, Set<String>> inputs;
  private final Map<String, Set<TokenMatch>> tokenMatches;
  private final BsonDocument declarations;
  private final Map<String, Integer> costs;
  private final Map<String, Kind> kinds;

  public enum Kind {
    NUMBER,
    DATE,
    BOOLEAN,
    NULLISH,
    UNKNOWN
  }

  public Kind kind(String name) {
    return this.kinds.get(name);
  }

  // Lucene can retire a scorer without a close callback. Keep only a weak reference
  // and a charge for each table. Under pressure reclaim the oldest charge, even if its
  // accessor is still live or the GC has not run since the previous cursor batch.
  private final LinkedHashMap<WeakReference<MemoTable>, Integer> tables = new LinkedHashMap<>();
  private int cacheEntries;

  /** Owned by a single leaf accessor. Other workers can evict it by replacing its map. */
  public final class MemoTable {
    private final WeakReference<MemoTable> handle = new WeakReference<>(this);
    private volatile Map<BsonValue, BsonValue> entries = Map.of();

    public @Nullable BsonValue get(BsonValue key) {
      return this.entries.get(key);
    }

    public boolean admit(BsonValue key, BsonValue value) {
      synchronized (tables) {
        if (this.entries.size() >= 1024) {
          return false;
        }
        if (cacheEntries == 4096) {
          var oldest = tables.pollFirstEntry();
          cacheEntries -= oldest.getValue();
          var evicted = oldest.getKey().get();
          if (evicted != null) {
            evicted.entries = Map.of();
          }
        }
        if (this.entries.isEmpty()) {
          this.entries = new HashMap<>();
        }
        // Only this table's owner writes the map. Eviction never mutates a map in use.
        if (this.entries.put(key, value) != null) {
          return false;
        }
        tables.put(this.handle, this.entries.size());
        cacheEntries++;
        return true;
      }
    }

    public void discard() {
      synchronized (tables) {
        cacheEntries -= this.entries.size();
        this.entries = Map.of();
        tables.remove(this.handle);
      }
    }
  }

  public static final class EvaluationException extends IllegalArgumentException
      implements UserFacingException {
    public EvaluationException(String message) {
      super(message);
    }
  }

  private ComputedFields(
      BsonDocument declarations,
      Map<String, Evaluator> expressions,
      Map<String, Set<String>> inputs,
      Map<String, Set<TokenMatch>> tokenMatches,
      Map<String, Integer> costs) {
    this.costs = Map.copyOf(costs);
    var known = new HashMap<String, Kind>();
    for (String name : expressions.keySet()) {
      inferDefinition(name, declarations, known);
    }
    this.kinds = Map.copyOf(known);
    this.declarations = declarations.clone();
    this.expressions = Collections.unmodifiableMap(expressions);
    this.inputs = Map.copyOf(inputs);
    this.tokenMatches = Map.copyOf(tokenMatches);
  }

  public static ComputedFields parse(BsonDocument definitions) throws BsonParseException {
    if (definitions instanceof RawBsonDocument raw) {
      // Validate before the driver's map decoder collapses duplicate names or recursively
      // materializes an arbitrarily deep expression. Retain only the declarations' bytes.
      try (var reader = new BsonBinaryReader(raw.getByteBuffer().asNIO().slice())) {
        scanContainer(reader, false, 0, new int[1]);
      }
      return parse(raw.decode(new BsonDocumentCodec()));
    }
    var expressions = new LinkedHashMap<String, Evaluator>();
    var inputs = new HashMap<String, Set<String>>();
    var tokenMatches = new HashMap<String, Set<TokenMatch>>();
    var parser = new Compiler();
    var costs = new HashMap<String, Integer>();
    var localDepths = new HashMap<String, Integer>();
    var inputDepths = new HashMap<String, Map<String, Integer>>();
    for (var entry : definitions.entrySet()) {
      var name = entry.getKey();
      validatePath(name);
      if (name.equals("_id") || name.startsWith("_id.")) {
        throw invalid("cannot declare " + name);
      }
      var references = new HashMap<String, Integer>();
      int before = parser.nodes;
      parser.maxDepth = 0;
      parser.tokenMatches.clear();
      var field = parser.reference(name);
      field.expression = parser.compile(entry.getValue(), references, 1);
      expressions.put(field.name, field);
      tokenMatches.put(name, Set.copyOf(parser.tokenMatches));
      costs.put(name, parser.nodes - before);
      localDepths.put(name, parser.maxDepth);
      inputDepths.put(name, references);
      inputs.put(name, Set.copyOf(references.keySet()));
    }
    var heights = new HashMap<String, Integer>();
    for (String name : expressions.keySet()) {
      checkAncestors(name, expressions.keySet());
      for (String input : inputs.get(name)) {
        checkAncestors(input, expressions.keySet());
      }
      // Indexed token paths can name distinct root and child columns. Shadowing depends on
      // the declaration's mapping scope, which is only available when binding the request.
      height(name, inputDepths, localDepths, heights, new HashSet<>());
    }
    return new ComputedFields(definitions, expressions, inputs, tokenMatches, costs);
  }

  private static void scanContainer(BsonBinaryReader reader, boolean array, int depth, int[] count)
      throws BsonParseException {
    if (depth > 130) {
      throw invalid("expression depth exceeded");
    }
    if (array) {
      reader.readStartArray();
    } else {
      reader.readStartDocument();
    }
    var names = new HashSet<String>();
    for (var type = reader.readBsonType();
        type != BsonType.END_OF_DOCUMENT;
        type = reader.readBsonType()) {
      if (++count[0] > 8192) {
        throw invalid("expression size exceeded");
      }
      if (!array && !names.add(reader.readName())) {
        throw invalid("duplicate expression or declaration name");
      }
      // Containers hold expression syntax. Reject impossible literal tags before the
      // document codec can allocate their payload (including in an unselected branch).
      switch (type) {
        case ARRAY, DOCUMENT -> scanContainer(reader, type == BsonType.ARRAY, depth + 1, count);
        case INT32, INT64, DOUBLE, DATE_TIME, BOOLEAN, NULL, STRING -> reader.skipValue();
        case DECIMAL128 -> throw invalid("Decimal128 literals are unsupported");
        case JAVASCRIPT_WITH_SCOPE -> throw invalid("unsupported literal " + type);
        default -> throw invalid("expected a scalar or one expression operator");
      }
    }
    if (array) {
      reader.readEndArray();
    } else {
      reader.readEndDocument();
    }
  }

  // The graph is acyclic and bounded before this pass. UNKNOWN reads retain their BSON tag.
  private static Kind inferDefinition(
      String name, BsonDocument definitions, Map<String, Kind> known) {
    var kind = known.get(name);
    if (kind != null) {
      return kind;
    }
    var value = definitions.get(name);
    if (value == null) {
      return Kind.UNKNOWN;
    }
    var result = infer(value, definitions, known);
    known.put(name, result);
    return result;
  }

  private static Kind infer(BsonValue value, BsonDocument definitions, Map<String, Kind> known) {
    if (value.isString()) {
      return inferDefinition(value.asString().getValue().substring(1), definitions, known);
    }
    if (value.isBoolean()) {
      return Kind.BOOLEAN;
    }
    if (value.isNull()) {
      return Kind.NULLISH;
    }
    if (value.isNumber()) {
      return Kind.NUMBER;
    }
    if (value.isDateTime()) {
      return Kind.DATE;
    }
    var doc = value.asDocument();
    String op = doc.getFirstKey();
    var operands = doc.get(op);
    return switch (op) {
      case "$multiply", "$divide" ->
          operands.asArray().stream()
                  .anyMatch(child -> infer(child, definitions, known) == Kind.NULLISH)
              ? Kind.NULLISH
              : Kind.NUMBER;
      case "$subtract" -> {
        var a = infer(operands.asArray().getFirst(), definitions, known);
        var b = infer(operands.asArray().getLast(), definitions, known);
        if (a == Kind.NULLISH || b == Kind.NULLISH) yield Kind.NULLISH;
        yield a == Kind.NUMBER || b == Kind.DATE
            ? Kind.NUMBER
            : a == Kind.DATE && b == Kind.NUMBER ? Kind.DATE : Kind.UNKNOWN;
      }
      case "$add", "$cond", "$ifNull" -> {
        List<BsonValue> choices =
            operands.isDocument()
                ? List.of(operands.asDocument().get("then"), operands.asDocument().get("else"))
                : op.equals("$cond") ? operands.asArray().subList(1, 3) : operands.asArray();
        var kinds = new HashSet<Kind>();
        for (var child : choices) {
          kinds.add(infer(child, definitions, known));
        }
        if (op.equals("$add")) {
          if (kinds.contains(Kind.NULLISH)) yield Kind.NULLISH;
          if (kinds.contains(Kind.DATE)) yield Kind.DATE;
          yield kinds.contains(Kind.UNKNOWN) ? Kind.UNKNOWN : Kind.NUMBER;
        }
        kinds.remove(Kind.NULLISH);
        yield kinds.isEmpty()
            ? Kind.NULLISH
            : kinds.size() == 1 ? kinds.iterator().next() : Kind.UNKNOWN;
      }
      default -> Kind.BOOLEAN;
    };
  }

  private static void validatePath(String name) throws BsonParseException {
    if (name.length() > 4096 || name.chars().filter(c -> c == '.').count() >= 100) {
      throw invalid("path exceeds supported length or depth");
    }
    for (String part : name.split("\\.", -1)) {
      if (part.isEmpty() || part.startsWith("$") || part.indexOf(0) >= 0) {
        throw invalid("invalid path " + name);
      }
    }
  }

  private static void checkAncestors(String path, Set<String> definitions)
      throws BsonParseException {
    for (int end = path.indexOf('.'); end >= 0; end = path.indexOf('.', end + 1)) {
      if (definitions.contains(path.substring(0, end))) {
        throw invalid("cannot traverse computed scalar at " + path);
      }
    }
  }

  private static int height(
      String name,
      Map<String, Map<String, Integer>> inputs,
      Map<String, Integer> localDepths,
      Map<String, Integer> heights,
      Set<String> visiting)
      throws BsonParseException {
    if (heights.containsKey(name)) {
      return heights.get(name);
    }
    if (!visiting.add(name)) {
      throw invalid("cyclic reference to " + name);
    }
    if (visiting.size() > 64) {
      throw invalid("dependency depth exceeds 64");
    }
    @Var int depth = localDepths.get(name);
    for (var ref : inputs.get(name).entrySet()) {
      int child =
          inputs.containsKey(ref.getKey())
              ? height(ref.getKey(), inputs, localDepths, heights, visiting)
              : 0;
      depth = Math.max(depth, ref.getValue() + child);
    }
    if (depth > 64) {
      throw invalid("dependency depth exceeds 64");
    }
    visiting.remove(name);
    heights.put(name, depth);
    return depth;
  }

  private static BsonParseException invalid(String reason) {
    return new BsonParseException(reason, Optional.of(FieldPath.newRoot("computedFields")));
  }

  public static Optional<FieldPath> owner(String name, SearchIndexDefinition index)
      throws InvalidQueryException {
    @Var Optional<FieldPath> result = Optional.empty();
    for (var prefix : FieldPath.parse(name).getPathHierarchy()) {
      var scopes = index.embeddedScopes(prefix.toString());
      if (!scopes.isEmpty()) {
        InvalidQueryException.validate(
            scopes.size() == 1 && !prefix.toString().equals(name),
            "Ambiguous or structural embedded path %s",
            prefix);
        result = Optional.of(prefix);
      }
    }
    return result;
  }

  public Set<String> names() {
    return this.expressions.keySet();
  }

  public Set<String> inputs(String name) {
    return this.inputs.get(name);
  }

  public Set<TokenMatch> tokenMatches(String name) {
    return this.tokenMatches.get(name);
  }

  /** Limit initial memoization to costly expressions with one direct physical dependency. */
  public Optional<String> cacheInput(String name) {
    var dependencies = inputs(name);
    if (this.costs.get(name) < 8 || dependencies.size() != 1 || !tokenMatches(name).isEmpty()) {
      return Optional.empty();
    }
    String input = dependencies.iterator().next();
    return this.expressions.containsKey(input) ? Optional.empty() : Optional.of(input);
  }

  public int cost(String name) {
    return this.costs.get(name);
  }

  public BsonDocument toBson() {
    return this.declarations.clone();
  }

  public BsonValue evaluate(String name, Function<String, BsonValue> source) {
    return evaluate(
        name,
        source,
        match -> {
          var value = source.apply(match.path());
          return value.isString() && value.asString().getValue().equals(match.literal());
        });
  }

  public BsonValue evaluate(
      String name, Function<String, BsonValue> source, Predicate<TokenMatch> matches) {
    return evaluator(name).evaluate(source, matches);
  }

  /** Resolve an external name once before evaluating a sequence of documents. */
  public Evaluator evaluator(String name) {
    var field = this.expressions.get(name);
    return field == null ? new Evaluator(name) : field;
  }

  /** Shared by all references to one name in a parse. Holds no binding or document state. */
  public static final class Evaluator {
    private final String name;
    // Linked once during parsing, including for forward references. Stored inputs stay unlinked.
    private @Nullable Expression expression;

    private Evaluator(String name) {
      this.name = name;
    }

    public BsonValue evaluate(Function<String, BsonValue> source, Predicate<TokenMatch> matches) {
      try {
        return new Evaluation(source, matches).compute(this);
      } catch (IllegalArgumentException | ArithmeticException e) {
        throw evaluationError(this.name, e);
      }
    }
  }

  public static EvaluationException evaluationError(String name, RuntimeException cause) {
    return new EvaluationException(
        "Error evaluating computed field " + name + ": " + cause.getMessage());
  }

  private static final class Evaluation {
    private final Function<String, BsonValue> source;
    private final Predicate<TokenMatch> matches;
    // Grow with reached inputs only. Even a memo hit must not compare long declaration names.
    private final Map<Evaluator, BsonValue> memo = new IdentityHashMap<>(4);

    Evaluation(Function<String, BsonValue> source, Predicate<TokenMatch> matches) {
      this.source = source;
      this.matches = matches;
    }

    BsonValue read(Evaluator field) {
      var cached = this.memo.get(field);
      if (cached != null) {
        return cached;
      }
      var value = compute(field);
      this.memo.put(field, value);
      return value;
    }

    BsonValue compute(Evaluator field) {
      var name = field.name;
      var expression = field.expression;
      var value = expression == null ? this.source.apply(name) : expression.evaluate(this);
      if (value.isDecimal128()) {
        throw new EvaluationException("Unsupported Decimal128 operand at " + name);
      }
      if (expression != null
          && value != MISSING
          && !value.isNull()
          && !value.isNumber()
          && !value.isDateTime()
          && !value.isBoolean()) {
        throw new EvaluationException("Unsupported " + value.getBsonType() + " result at " + name);
      }
      return value;
    }
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof ComputedFields that && this.declarations.equals(that.declarations);
  }

  @Override
  public int hashCode() {
    return this.declarations.hashCode();
  }

  private static final class Compiler {
    private int nodes;
    private int maxDepth;
    private final Map<String, Evaluator> fields = new HashMap<>();
    // Keep one key across declarations so both the comparison and its dependency set
    // refer to the same instance. Binding resolves that key separately in each scope.
    private final Map<TokenMatch, TokenMatch> tokenKeys = new HashMap<>();
    private final Set<TokenMatch> tokenMatches = new HashSet<>();

    private Evaluator reference(String name) {
      return this.fields.computeIfAbsent(name, Evaluator::new);
    }

    private void countNodes(int count, int depth) throws BsonParseException {
      this.nodes += count;
      this.maxDepth = Math.max(this.maxDepth, depth);
      if (this.nodes > 2048 || depth > 64) {
        throw invalid("expression size or depth exceeded");
      }
    }

    Expression compile(BsonValue value, Map<String, Integer> references, int depth)
        throws BsonParseException {
      countNodes(1, depth);
      if (value.isString() && value.asString().getValue().startsWith("$")) {
        String path = value.asString().getValue().substring(1);
        validatePath(path);
        var input = reference(path);
        references.merge(input.name, depth, Math::max);
        return evaluation -> evaluation.read(input);
      }
      if (value.isDecimal128()) {
        throw invalid("Decimal128 literals are unsupported");
      }
      if (value.isNumber() || value.isDateTime() || value.isNull() || value.isBoolean()) {
        return read -> value;
      }
      if (!value.isDocument() || value.asDocument().size() != 1) {
        throw invalid("expected a scalar or one expression operator");
      }
      String op = value.asDocument().getFirstKey();
      var params = value.asDocument().get(op);
      List<BsonValue> args;
      if (op.equals("$cond")
          && params.isDocument()
          && params.asDocument().keySet().equals(Set.of("if", "then", "else"))) {
        var cond = params.asDocument();
        args = List.of(cond.get("if"), cond.get("then"), cond.get("else"));
      } else if (params.isArray()) {
        args = params.asArray();
      } else {
        throw invalid(op + " requires an operand array");
      }
      boolean valid =
          switch (op) {
            case "$cond" -> args.size() == 3;
            case "$ifNull" -> args.size() >= 2;
            case "$add", "$multiply", "$and", "$or" -> true;
            case "$subtract", "$divide", "$eq", "$ne", "$lt", "$lte", "$gt", "$gte" ->
                args.size() == 2;
            default -> throw invalid("unknown expression " + op);
          };
      if (!valid) {
        throw invalid("invalid operand count for " + op);
      }
      if ((op.equals("$eq") || op.equals("$ne"))
          && args.getFirst().isString()
          && args.getLast().isString()) {
        String left = args.getFirst().asString().getValue();
        String right = args.getLast().asString().getValue();
        boolean fieldFirst = left.startsWith("$");
        if (fieldFirst != right.startsWith("$")) {
          countNodes(2, depth + 1);
          String path = (fieldFirst ? left : right).substring(1);
          validatePath(path);
          var match =
              this.tokenKeys.computeIfAbsent(
                  new TokenMatch(path, fieldFirst ? right : left), Function.identity());
          this.tokenMatches.add(match);
          boolean equal = op.equals("$eq");
          return read -> BsonBoolean.valueOf(read.matches.test(match) == equal);
        }
      }
      var children = new ArrayList<Expression>();
      for (var child : args) {
        children.add(compile(child, references, depth + 1));
      }
      return read -> apply(op, children, read);
    }
  }

  private static boolean truth(BsonValue v) {
    if (v == MISSING || v.isNull()) {
      return false;
    }
    if (v.isBoolean()) {
      return v.asBoolean().getValue();
    }
    if (v.isNumber()) {
      return ComputedNumbers.compare(v, new BsonInt32(0)) != 0;
    }
    if (v.isDateTime()) {
      return true;
    }
    throw new IllegalArgumentException("Invalid computed condition operand");
  }

  private static BsonValue apply(String op, List<Expression> args, Evaluation read) {
    switch (op) {
      case "$cond":
        return args.get(truth(args.getFirst().evaluate(read)) ? 1 : 2).evaluate(read);
      case "$ifNull":
        for (int i = 0; i < args.size() - 1; i++) {
          var v = args.get(i).evaluate(read);
          if (v.getBsonType() != BsonType.UNDEFINED && !v.isNull()) {
            return v;
          }
        }
        return args.getLast().evaluate(read);
      case "$and", "$or":
        boolean conjunction = op.equals("$and");
        for (var child : args) {
          if (truth(child.evaluate(read)) != conjunction) {
            return BsonBoolean.valueOf(!conjunction);
          }
        }
        return BsonBoolean.valueOf(conjunction);
      case "$multiply":
        var product = new ComputedNumbers.Product();
        for (var child : args) {
          var value = child.evaluate(read);
          if (value == MISSING || value.isNull()) return BsonNull.VALUE;
          product.multiply(value);
        }
        return product.result();
      case "$add":
        @Var BsonValue acc = new BsonInt32(0);
        @Var boolean allInt32 = true;
        for (var child : args) {
          var value = child.evaluate(read);
          allInt32 &= value.isInt32();
          acc = ComputedNumbers.arithmetic(op, acc, value);
          if (acc.isNull()) return acc;
        }
        if (allInt32 && acc.isInt64()) {
          long sum = acc.asInt64().getValue();
          if (sum == (int) sum) return new BsonInt32((int) sum);
        }
        return acc;
      case "$subtract", "$divide":
        return ComputedNumbers.arithmetic(
            op, args.getFirst().evaluate(read), args.getLast().evaluate(read));
      default:
        var left = args.getFirst().evaluate(read);
        var right = args.getLast().evaluate(read);
        int order = ComputedNumbers.compare(left, right);
        return BsonBoolean.valueOf(
            switch (op) {
              case "$gt" -> order > 0;
              case "$gte" -> order >= 0;
              case "$lt" -> order < 0;
              case "$lte" -> order <= 0;
              case "$eq" -> order == 0;
              case "$ne" -> order != 0;
              default -> throw new AssertionError(op);
            });
    }
  }
}
