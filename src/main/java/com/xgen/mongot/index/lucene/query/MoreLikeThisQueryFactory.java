package com.xgen.mongot.index.lucene.query;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.analyzer.wrapper.QueryAnalyzerWrapper;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.context.SearchQueryFactoryContext;
import com.xgen.mongot.index.path.string.StringFieldPath;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.operators.MoreLikeThisOperator;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.QueryCancellation;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.analysis.tokenattributes.TermFrequencyAttribute;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.queries.mlt.MoreLikeThis;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TermRangeQuery;
import org.apache.lucene.search.similarities.ClassicSimilarity;
import org.apache.lucene.util.PriorityQueue;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MoreLikeThisQueryFactory {
  private static class FieldAndText {
    final FieldPath path;
    final String text;

    public FieldAndText(FieldPath path, String text) {
      this.text = text;
      this.path = path;
    }
  }

  private static final Logger LOG = LoggerFactory.getLogger(MoreLikeThisQueryFactory.class);
  private static final int MIN_DOCUMENT_FREQUENCY = 2;
  private static final ClassicSimilarity TERM_SELECTION_SIMILARITY = new ClassicSimilarity();

  private record Candidate(Query query, float weight) {}

  /** Query-owned term selection shared by the partition query factories. */
  public static final class TermSelection {
    private final List<IndexReader> partitions;
    private final Map<MoreLikeThisOperator, Query> queries = new HashMap<>();

    // The caller owns these readers until every partition has finished constructing its query.
    public TermSelection(List<IndexReader> partitions) {
      this.partitions = List.copyOf(partitions);
    }

    private synchronized Query select(
        MoreLikeThisOperator operator,
        MoreLikeThisQueryFactory factory,
        Optional<ComputedBinding> fields)
        throws InvalidQueryException {
      QueryCancellation.check();
      @Var var query = this.queries.get(operator);
      if (query == null) {
        query = factory.selectTerms(operator, this.partitions, fields);
        this.queries.put(operator, query);
      }
      return query;
    }
  }

  private final SearchQueryFactoryContext context;
  private final QueryAnalyzerWrapper perFieldAnalyzer;

  MoreLikeThisQueryFactory(
      SearchQueryFactoryContext context, QueryAnalyzerWrapper perFieldAnalyzer) {
    this.context = context;
    this.perFieldAnalyzer = perFieldAnalyzer;
  }

  Query fromOperator(
      MoreLikeThisOperator moreLikeThisOperator, SingleQueryContext singleQueryContext)
      throws InvalidQueryException {
    var selection = singleQueryContext.getTermSelection();
    return selection.isPresent()
        ? selection.get().select(moreLikeThisOperator, this, singleQueryContext.computed())
        : selectTerms(
            moreLikeThisOperator,
            List.of(singleQueryContext.getIndexReader()),
            singleQueryContext.computed());
  }

  private Query selectTerms(
      MoreLikeThisOperator moreLikeThisOperator,
      List<IndexReader> readers,
      Optional<ComputedBinding> fields)
      throws InvalidQueryException {
    var like = moreLikeThisOperator.like();

    List<FieldAndText> inputFieldAndTextPairs = new ArrayList<>();

    for (BsonDocument doc : like) {
      visitRootDocument(doc, inputFieldAndTextPairs);
    }

    fields.ifPresent(
        binding ->
            inputFieldAndTextPairs.removeIf(pair -> binding.hides(pair.path, Optional.empty())));

    // The fields that we'll be searching. This includes multis as well, so if the document is
    // {a: "hello"} and "a" is a multi field, we'll search in the multis too - that's why the
    // values in this map are a list.
    Map<FieldPath, List<String>> fieldToLuceneFieldName =
        getAllLuceneFieldNamesForPaths(inputFieldAndTextPairs);

    try {
      var layouts =
          fieldToLuceneFieldName.values().stream()
              .flatMap(Collection::stream)
              .distinct()
              .collect(Collectors.groupingBy(FieldName::withoutStringLayout));
      if (readers.size() > 1 || layouts.values().stream().anyMatch(layout -> layout.size() > 1)) {
        var logicalFields = new HashMap<FieldPath, List<String>>();
        fieldToLuceneFieldName.forEach(
            (path, physical) -> {
              var names = physical.stream().map(FieldName::withoutStringLayout).distinct().toList();
              logicalFields.put(path, names);
            });
        return likeAcrossLayouts(
            readers, layouts, getLuceneMoreLikeThisInput(inputFieldAndTextPairs, logicalFields));
      }
      MoreLikeThis moreLikeThis =
          createLuceneMoreLikeThis(readers.getFirst(), fieldToLuceneFieldName);
      return moreLikeThis.like(
          getLuceneMoreLikeThisInput(inputFieldAndTextPairs, fieldToLuceneFieldName));
    } catch (IOException e) {
      LOG.error("Error while creating moreLikeThisQuery", e);
      throw new InvalidQueryException(e.getMessage());
    }
  }

  // Use Lucene's MLT frequency, IDF and term limits, with one candidate per logical field/term.
  // Counting the disjunction counts a document once, even if both layouts contain the term.
  private Query likeAcrossLayouts(
      List<IndexReader> readers,
      Map<String, List<String>> layouts,
      Map<String, Collection<Object>> input)
      throws IOException {
    var searchers = readers.stream().map(MoreLikeThisQueryFactory::termSelectionSearcher).toList();
    // Match Lucene MoreLikeThis's heap and replace-top behavior at the term limit.
    var best =
        new PriorityQueue<Candidate>(MoreLikeThis.DEFAULT_MAX_QUERY_TERMS) {
          @Override
          protected boolean lessThan(Candidate first, Candidate second) {
            return first.weight() < second.weight();
          }
        };
    for (var field : layouts.entrySet()) {
      var physicalFields = field.getValue();
      @Var long numDocs = -1;
      for (var term :
          exampleTermFrequencies(field.getKey(), input.get(field.getKey())).entrySet()) {
        QueryCancellation.check();
        var clauses = new BooleanQuery.Builder();
        var queries = new ArrayList<Query>();
        @Var long physicalDocFreq = 0;
        for (String physical : physicalFields) {
          var key = new Term(physical, term.getKey());
          @Var long frequency = 0;
          for (var reader : readers) {
            frequency += reader.docFreq(key);
          }
          if (frequency > 0) {
            physicalDocFreq += frequency;
            var query = new TermQuery(key);
            queries.add(query);
            clauses.add(query, BooleanClause.Occur.SHOULD);
          }
        }
        if (physicalDocFreq < MIN_DOCUMENT_FREQUENCY) {
          continue;
        }
        long docFreq =
            readers.size() == 1 && physicalFields.size() == 1
                ? physicalDocFreq
                : countDocuments(
                    searchers, queries.size() == 1 ? queries.getFirst() : clauses.build());
        if (docFreq < MIN_DOCUMENT_FREQUENCY) {
          continue;
        }
        if (numDocs < 0) {
          numDocs = fieldDocumentCount(readers, searchers, physicalFields);
        }
        float weight = term.getValue() * TERM_SELECTION_SIMILARITY.idf(docFreq, numDocs);
        if (best.size() < MoreLikeThis.DEFAULT_MAX_QUERY_TERMS) {
          best.add(new Candidate(StringPathQuery.combineFields(queries), weight));
        } else if (weight > best.top().weight()) {
          best.updateTop(new Candidate(StringPathQuery.combineFields(queries), weight));
        }
      }
    }
    var result = new BooleanQuery.Builder();
    while (best.size() > 0) {
      result.add(best.pop().query(), BooleanClause.Occur.SHOULD);
    }
    return result.build();
  }

  private static long fieldDocumentCount(
      List<IndexReader> readers, List<IndexSearcher> searchers, List<String> physicalFields)
      throws IOException {
    @Var long count = 0;
    for (int i = 0; i < readers.size(); i++) {
      QueryCancellation.check();
      var reader = readers.get(i);
      @Var long physicalCount = 0;
      var present = new ArrayList<String>();
      for (var field : physicalFields) {
        int documents = reader.getDocCount(field);
        if (documents > 0) {
          present.add(field);
          physicalCount += documents;
        }
      }
      if (present.size() < 2) {
        count += physicalCount;
      } else {
        // A document can have indexed terms in both layouts. Use their union as the denominator.
        var union = new BooleanQuery.Builder();
        for (var field : present) {
          union.add(new TermRangeQuery(field, null, null, true, true), BooleanClause.Occur.SHOULD);
        }
        count += searchers.get(i).count(union.build());
      }
    }
    return count;
  }

  private static IndexSearcher termSelectionSearcher(IndexReader reader) {
    var searcher = new IndexSearcher(reader);
    searcher.setQueryCache(null);
    searcher.setTimeout(
        () -> {
          QueryCancellation.check();
          return false;
        });
    return searcher;
  }

  private static long countDocuments(List<IndexSearcher> searchers, Query term) throws IOException {
    @Var long count = 0;
    for (var searcher : searchers) {
      QueryCancellation.check();
      count += searcher.count(term);
    }
    return count;
  }

  private Map<String, Integer> exampleTermFrequencies(String field, Collection<Object> values)
      throws IOException {
    var frequencies = new HashMap<String, Integer>();
    for (Object value : values) {
      try (var stream = this.perFieldAnalyzer.tokenStream(field, value.toString())) {
        var term = stream.addAttribute(CharTermAttribute.class);
        var frequency = stream.addAttribute(TermFrequencyAttribute.class);
        stream.reset();
        for (int count = 0;
            count < MoreLikeThis.DEFAULT_MAX_NUM_TOKENS_PARSED && stream.incrementToken();
            count++) {
          String word = term.toString();
          // Keep the same insertion order within hash collisions as Lucene MoreLikeThis.
          frequencies.put(word, frequencies.getOrDefault(word, 0) + frequency.getTermFrequency());
        }
        stream.end();
      }
    }
    return frequencies;
  }

  private Map<String, Collection<Object>> getLuceneMoreLikeThisInput(
      List<FieldAndText> inputFieldAndTextPairs,
      Map<FieldPath, List<String>> fieldToAllLuceneNames) {

    Map<String, Collection<Object>> moreLikeThisInput = new HashMap<>();
    for (FieldAndText fieldAndText : inputFieldAndTextPairs) {
      if (fieldToAllLuceneNames.containsKey(fieldAndText.path)) {
        for (String luceneFieldName : fieldToAllLuceneNames.get(fieldAndText.path)) {
          moreLikeThisInput
              .computeIfAbsent(luceneFieldName, k -> new ArrayList<>())
              .add(fieldAndText.text);
        }
      }
    }
    return moreLikeThisInput;
  }

  /** Lucene's MoreLikeThis needs a specific setup, and we do that in this method. */
  private MoreLikeThis createLuceneMoreLikeThis(
      IndexReader reader, Map<FieldPath, List<String>> fieldToLuceneFieldName) throws IOException {

    String[] fieldNames =
        fieldToLuceneFieldName.values().stream().flatMap(Collection::stream).toArray(String[]::new);

    MoreLikeThis moreLikeThis = new MoreLikeThis(reader);

    // Lucene's default is 2, so if a word appears only once in "like", we'll ignore it, which is
    // a bad idea in practice. By setting to 0 we don't use minTermFreq at all.
    moreLikeThis.setMinTermFreq(0);

    // We want to search for a term only if it's present in at least two documents. Since MLT
    // is usually used by picking a document from a collection, every term will be present in at
    // least that document. If it's only present in the input document, it would be wasteful to
    // search based on it.
    moreLikeThis.setMinDocFreq(MIN_DOCUMENT_FREQUENCY);

    moreLikeThis.setFieldNames(fieldNames);
    moreLikeThis.setAnalyzer(this.perFieldAnalyzer);
    return moreLikeThis;
  }

  /**
   * Given a list of FieldPaths, we return the set all of indexed Lucene fields (including multis)
   * grouped by their corresponding FieldPath.
   */
  private Map<FieldPath, List<String>> getAllLuceneFieldNamesForPaths(List<FieldAndText> input) {

    Map<FieldPath, List<String>> fieldToAllLuceneFields = new HashMap<>();

    for (FieldAndText fieldAndText : input) {
      var stringFieldPath = new StringFieldPath(fieldAndText.path);
      // No point in searching in fields that are not indexed.
      if (!this.context
          .getQueryTimeMappingChecks()
          .isStringFieldIndexed(stringFieldPath, Optional.empty())) {
        continue;
      }

      if (!fieldToAllLuceneFields.containsKey(fieldAndText.path)) {
        // We're searching with all possible analyzers for a field as that might lead to better
        // results.
        // TODO(CLOUDP-123402): Figure out how this works for embedded.
        fieldToAllLuceneFields.put(
            fieldAndText.path,
            this.context.getAllLuceneFieldNames(stringFieldPath, Optional.empty()));
      }
    }
    return fieldToAllLuceneFields;
  }

  /**
   * Recursively traverses a BSON document to extract fields to be searched.
   *
   * @param doc The document.
   * @param fieldsToSearch We put the fields we'll search in here.
   */
  private void visitRootDocument(BsonDocument doc, List<FieldAndText> fieldsToSearch)
      throws InvalidQueryException {
    for (Map.Entry<String, BsonValue> entry : doc.entrySet()) {
      visitValue(entry.getValue(), FieldPath.newRoot(entry.getKey()), fieldsToSearch);
    }
  }

  private void visitDocument(BsonDocument doc, FieldPath path, List<FieldAndText> fieldsToSearch)
      throws InvalidQueryException {
    for (Map.Entry<String, BsonValue> entry : doc.entrySet()) {
      visitValue(entry.getValue(), path.newChild(entry.getKey()), fieldsToSearch);
    }
  }

  private void visitValue(BsonValue value, FieldPath path, List<FieldAndText> fieldsToSearch)
      throws InvalidQueryException {
    if (value.getBsonType() == BsonType.STRING) {
      visitString(value.asString(), path, fieldsToSearch);
    } else if (value.getBsonType() == BsonType.DOCUMENT) {
      visitDocument(value.asDocument(), path, fieldsToSearch);
    } else if (value.getBsonType() == BsonType.ARRAY) {
      for (BsonValue bsonValue : value.asArray()) {
        visitValue(bsonValue, path, fieldsToSearch);
      }
    }
  }

  private void visitString(
      BsonString bsonString, FieldPath path, List<FieldAndText> fieldsToSearch) {
    fieldsToSearch.add(new FieldAndText(path, bsonString.getValue()));
  }
}
