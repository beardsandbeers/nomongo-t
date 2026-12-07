package com.xgen.mongot.index.lucene.query;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.context.SearchQueryFactoryContext;
import com.xgen.mongot.index.lucene.query.util.SafeQueryBuilder;
import com.xgen.mongot.index.path.string.StringFieldPath;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.functionalinterfaces.CheckedFunction;
import java.util.ArrayList;
import java.util.Optional;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.queryparser.classic.ParseException;
import org.apache.lucene.queryparser.classic.QueryParser;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;

public class QueryStringParser extends QueryParser {

  private static final String DISALLOWED_FIELD_NAME_PREFIX = "$";

  private final AllDocsQueryFactory allDocsQueryFactory;
  private final SingleQueryContext singleQueryContext;
  private final Optional<FieldPath> embeddedRoot;
  private final Optional<SearchQueryFactoryContext> context;

  private QueryStringParser(
      AllDocsQueryFactory allDocsQueryFactory,
      SingleQueryContext singleQueryContext,
      Analyzer analyzer,
      String defaultField,
      Optional<FieldPath> embeddedRoot,
      Optional<SearchQueryFactoryContext> context) {
    super(defaultField, analyzer);
    this.context = context;
    this.allDocsQueryFactory = allDocsQueryFactory;
    this.singleQueryContext = singleQueryContext;
    this.embeddedRoot = embeddedRoot;
    Check.argNotEmpty(defaultField, "defaultField");
  }

  /**
   * This class extends Lucene's classic QueryParser to create a Lucene Query from their query
   * syntax. We are extending it as it lets us validate illegal field names such as $meta: which
   * could be used to exfiltrate customer data with a maliciously formed query.
   *
   * @param allDocsFactory A factory that produces a lucene query that matches all root documents
   * @param defaultAnalyzer The Analyzer applied to all search terms. Since queryString can operate
   *     on multiple fields, this analyzer should delegate on a per-field basis.
   * @param singleQueryContext Needed to construct AllDocsQuery
   * @param queryString Lucene Classic QueryString formatted query
   * @param defaultField The field to use when not prefixed with a ':'. This should be the
   *     user-visible field name, not the internal Lucene field.
   * @param embeddedRoot If an embedded root is provided, it is applied to all fields that appear in
   *     the query string
   * @return Lucene Query
   */
  static Query createQuery(
      AllDocsQueryFactory allDocsFactory,
      Analyzer defaultAnalyzer,
      SingleQueryContext singleQueryContext,
      String queryString,
      String defaultField,
      Optional<FieldPath> embeddedRoot)
      throws InvalidQueryException {
    return createQuery(
        allDocsFactory,
        defaultAnalyzer,
        singleQueryContext,
        queryString,
        defaultField,
        embeddedRoot,
        Optional.empty());
  }

  static Query createQuery(
      AllDocsQueryFactory allDocsFactory,
      Analyzer defaultAnalyzer,
      SingleQueryContext singleQueryContext,
      String queryString,
      String defaultField,
      Optional<FieldPath> embeddedRoot,
      Optional<SearchQueryFactoryContext> context)
      throws InvalidQueryException {
    Check.argNotEmpty(queryString, "queryString");
    Check.argNotEmpty(defaultField, "defaultField");

    try {
      // Note that we do not want to pass in the converted lucene field for the default field, as it
      // will be converted in getFieldQuery.
      QueryStringParser parser =
          new QueryStringParser(
              allDocsFactory,
              singleQueryContext,
              defaultAnalyzer,
              defaultField,
              embeddedRoot,
              context);
      return parser.parse(queryString);
    } catch (ParseException ex) {
      throw new InvalidQueryException(ex.getMessage());
    }
  }

  @Override
  protected Query getRangeQuery(
      String field,
      String lowerBound,
      String upperBound,
      boolean startInclusive,
      boolean endInclusive)
      throws ParseException {
    Check.argNotNull(field, "field");

    // Lucene optionally supports normalizing strings in RangeQueries that look like dates.
    // We index dates as longs though, so we call newRangeQuery directly to bypass date coercion
    return acrossFields(
        field,
        false,
        name -> super.newRangeQuery(name, lowerBound, upperBound, startInclusive, endInclusive));
  }

  @Override
  protected Query getWildcardQuery(String field, String termStr) throws ParseException {
    Check.argNotNull(field, "field");
    Check.argNotNull(termStr, "termStr");
    if ("*".equals(field) && "*".equals(termStr)) {
      return this.allDocsQueryFactory.fromAllDocuments(this.singleQueryContext);
    }

    return acrossFields(field, false, name -> super.getWildcardQuery(name, termStr));
  }

  @Override
  protected Query getRegexpQuery(String field, String termStr) throws ParseException {
    Check.argNotNull(field, "field");
    Check.argNotNull(termStr, "termStr");

    try {
      return acrossFields(field, false, name -> super.getRegexpQuery(name, termStr));
    } catch (IllegalArgumentException ex) {
      throw new ParseException(String.format("'%s' is not a valid regular expression", termStr));
    }
  }

  @Override
  protected Query getPrefixQuery(String field, String termStr) throws ParseException {
    Check.argNotNull(field, "field");
    Check.argNotNull(termStr, "termStr");

    return acrossFields(field, false, name -> super.getPrefixQuery(name, termStr));
  }

  @Override
  protected Query getFuzzyQuery(String field, String termStr, float minSimilarity)
      throws ParseException {
    Check.argNotNull(field, "field");
    Check.argNotNull(termStr, "termStr");

    return acrossFields(field, false, name -> super.getFuzzyQuery(name, termStr, minSimilarity));
  }

  @Override
  protected Query getFieldQuery(String field, String queryText, boolean quoted)
      throws ParseException {
    Check.argNotNull(field, "field");
    Check.argNotNull(queryText, "queryText");

    return acrossFields(field, quoted, name -> super.getFieldQuery(name, queryText, quoted));
  }

  @Override
  protected Query getFieldQuery(String field, String queryText, int slop) throws ParseException {
    int previous = getPhraseSlop();
    try {
      setPhraseSlop(slop);
      return getFieldQuery(field, queryText, true);
    } finally {
      setPhraseSlop(previous);
    }
  }

  private Query acrossFields(
      String field, boolean quoted, CheckedFunction<String, Query, ParseException> build)
      throws ParseException {
    String ordinary = getValidatedLuceneField(field);
    if (this.context.isEmpty()) {
      return build.apply(ordinary);
    }
    var factory = this.context.get();
    var path = new StringFieldPath(FieldPath.parse(field));
    var fields = factory.stringFields(path, this.embeddedRoot, false);
    if (!quoted && fields.size() == 1) {
      return build.apply(fields.getFirst());
    }
    var positions = quoted ? factory.stringFields(path, this.embeddedRoot, true) : fields;
    var queries = new ArrayList<Query>();
    @Var boolean removedPhrase = false;
    for (String physical : fields) {
      Query query = build.apply(physical);
      if (query == null) {
        continue;
      }
      if (quoted
          && !positions.contains(physical)
          && SafeQueryBuilder.containsPhraseQuery(Optional.of(query))) {
        removedPhrase = true;
        continue;
      }
      queries.add(query);
    }
    if (queries.isEmpty() && removedPhrase) {
      if (positions.isEmpty()
          && !factory.getFieldDefinitionResolver().allowsEmptyPhrase(path, this.embeddedRoot)) {
        throw new ParseException(
            "field " + path + " requires positions for quoted queryString phrases");
      }
      return new MatchNoDocsQuery("no eligible positions for quoted queryString phrase");
    }
    // Classic QueryParser omits stop-word-only clauses. Build the ordinary analyzer result
    // in that case so surrounding MUST/SHOULD composition keeps its existing behavior.
    return queries.isEmpty() ? build.apply(ordinary) : StringPathQuery.combineFields(queries);
  }

  /** Converts the user-provided field name into the internal Lucene field name. */
  private String getValidatedLuceneField(String userField) throws ParseException {
    if (userField.startsWith(DISALLOWED_FIELD_NAME_PREFIX)) {
      throw new ParseException(
          String.format("field %s cannot begin with %s", userField, DISALLOWED_FIELD_NAME_PREFIX));
    }

    FieldPath fieldPath = FieldPath.parse(userField);
    if (this.singleQueryContext
        .computed()
        .filter(fields -> fields.hides(fieldPath, this.embeddedRoot))
        .isPresent()) {
      throw new ParseException("queryString cannot read computed field " + userField);
    }
    return FieldName.TypeField.STRING.getLuceneFieldName(fieldPath, this.embeddedRoot);
  }
}
