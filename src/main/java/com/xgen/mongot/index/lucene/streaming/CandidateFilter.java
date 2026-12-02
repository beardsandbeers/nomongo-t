package com.xgen.mongot.index.lucene.streaming;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.lucene.query.custom.WrappedQuery;
import com.xgen.mongot.index.lucene.query.util.DisableBulkScorerQuery;
import com.xgen.mongot.index.query.DeadlineExceededException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.QueryTimeout;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.DisiWrapper;
import org.apache.lucene.search.DisjunctionDISIApproximation;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.PointInSetQuery;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IOSupplier;
import org.jetbrains.annotations.Nullable;

/** Membership of an ascending batch of leaf-local IDs. Iterators are fresh for each batch. */
interface CandidateFilter {
  int MAX_TERM_ITERATORS = 16;
  // Lucene postings decoders retain input and block buffers even on exact scans.
  long POSTINGS_ITERATOR_BYTES = 8L << 10;

  record PostingsLead(long cost, int iterators, IOSupplier<DocIdSetIterator> open) {
    DocIdSetIterator iterator(@Nullable DeepStreamMemory memory) throws IOException {
      if (memory != null) {
        memory.reserve(POSTINGS_ITERATOR_BYTES * this.iterators);
      }
      return this.open.get();
    }
  }

  PostingsLead EMPTY_LEAD = new PostingsLead(0, 0, DocIdSetIterator::empty);

  @FunctionalInterface
  interface MatchingDocConsumer {
    void accept(int doc) throws IOException;
  }

  void test(int[] docs, boolean[] matches) throws IOException;

  /** May stop once maxMatches distinct candidates are verified. Fewer matches must be exact. */
  default void test(int[] docs, boolean[] matches, int maxMatches) throws IOException {
    test(docs, matches);
  }

  CandidateFilter ALL = (docs, matches) -> Arrays.fill(matches, true);
  CandidateFilter NONE = (docs, matches) -> Arrays.fill(matches, false);

  /** Remove wrappers that only affect scoring, execution strategy or explain attribution. */
  static @Nullable Query unwrap(@Nullable Query query) {
    return switch (query) {
      case BoostQuery q -> unwrap(q.getQuery());
      case ConstantScoreQuery q -> unwrap(q.getQuery());
      case WrappedQuery q -> unwrap(q.getQuery());
      case DisableBulkScorerQuery q -> unwrap(q.innerQuery());
      case null, default -> query;
    };
  }

  /** A predicate whose postings lead, when available, contains exactly its matching IDs. */
  static @Nullable Query postingsPredicate(@Nullable Query filter) {
    return switch (unwrap(filter)) {
      case TermQuery term -> term;
      case TermInSetQuery terms -> terms;
      case IndexOrDocValuesQuery alternatives -> postingsPredicate(alternatives.getIndexQuery());
      case null, default -> null;
    };
  }

  /** A cheap superset small enough to check exhaustively, or null when the size is unknown. */
  static @Nullable PostingsLead postingsLead(
      LeafReaderContext leaf,
      @Nullable Query filter,
      int limit,
      QueryTimeout timeout,
      boolean chooseCheapest)
      throws IOException {
    if (timeout.shouldExit()) {
      throw new DeadlineExceededException();
    }
    var query = unwrap(filter);
    if (query instanceof MatchNoDocsQuery) {
      return EMPTY_LEAD;
    }
    if (query instanceof IndexOrDocValuesQuery q) {
      return postingsLead(leaf, q.getIndexQuery(), limit, timeout, chooseCheapest);
    }
    if (query instanceof TermQuery q) {
      int cost = leaf.reader().docFreq(q.getTerm());
      if (cost == 0) {
        return EMPTY_LEAD;
      }
      return cost <= limit
          ? new PostingsLead(cost, 1, () -> leaf.reader().postings(q.getTerm(), PostingsEnum.NONE))
          : null;
    }
    if (chooseCheapest && query instanceof TermInSetQuery q) {
      return termSetLead(leaf, q, limit, timeout);
    }
    if (query instanceof BooleanQuery q) {
      @Var PostingsLead best = null;
      for (var clause : q) {
        if (timeout.shouldExit()) {
          throw new DeadlineExceededException();
        }
        if (clause.isRequired()) {
          int maxCost = best == null ? limit : (int) Math.min(limit, best.cost() - 1);
          var lead = postingsLead(leaf, clause.query(), maxCost, timeout, chooseCheapest);
          if (lead != null) {
            if (!chooseCheapest || lead.cost() == 0) {
              return lead;
            }
            best = lead;
          }
        }
      }
      return best;
    }
    return null;
  }

  private static @Nullable PostingsLead termSetLead(
      LeafReaderContext leaf, TermInSetQuery query, int limit, QueryTimeout timeout)
      throws IOException {
    var terms = leaf.reader().terms(query.getField());
    if (terms == null) {
      return EMPTY_LEAD;
    }
    var dictionary = terms.iterator();
    var requested = query.getBytesRefIterator();
    @Var long cost = 0;
    @Var int present = 0;
    @Var int checked = 0;
    for (BytesRef term; (term = requested.next()) != null; ) {
      if ((checked++ & 255) == 0 && timeout.shouldExit()) {
        throw new DeadlineExceededException();
      }
      if (!dictionary.seekExact(term)) {
        continue;
      }
      cost += dictionary.docFreq();
      // Only retain a bounded set of postings and use it when its total work beats a vector scan.
      if (++present > MAX_TERM_ITERATORS || cost > limit) {
        return null;
      }
    }
    return present == 0
        ? EMPTY_LEAD
        : new PostingsLead(cost, present, () -> openTermSetLead(leaf, query, timeout));
  }

  private static DocIdSetIterator openTermSetLead(
      LeafReaderContext leaf, TermInSetQuery query, QueryTimeout timeout) throws IOException {
    var dictionary = leaf.reader().terms(query.getField()).iterator();
    var requested = query.getBytesRefIterator();
    var postings = new ArrayList<DisiWrapper>();
    @Var int checked = 0;
    for (BytesRef term; (term = requested.next()) != null; ) {
      if ((checked++ & 255) == 0 && timeout.shouldExit()) {
        throw new DeadlineExceededException();
      }
      if (!dictionary.seekExact(term)) {
        continue;
      }
      var scorer =
          new ConstantScoreScorer(
              0f, ScoreMode.COMPLETE_NO_SCORES, dictionary.postings(null, PostingsEnum.NONE));
      postings.add(new DisiWrapper(scorer, false));
    }
    return DisjunctionDISIApproximation.of(postings, Long.MAX_VALUE);
  }

  static CandidateFilter compile(
      IndexSearcher searcher, LeafReaderContext leaf, @Nullable Query query) throws IOException {
    return compile(searcher, leaf, query, null);
  }

  static CandidateFilter compile(
      IndexSearcher searcher,
      LeafReaderContext leaf,
      @Nullable Query query,
      @Nullable DeepStreamMemory memory)
      throws IOException {
    return compile(searcher, leaf, query, memory, false);
  }

  static CandidateFilter compile(
      IndexSearcher searcher,
      LeafReaderContext leaf,
      @Nullable Query filter,
      @Nullable DeepStreamMemory memory,
      boolean cachePointRanges)
      throws IOException {
    return compileAfterMatch(searcher, leaf, filter, memory, cachePointRanges, null);
  }

  /** Membership for documents already known to satisfy the supplied subquery. */
  static CandidateFilter compileAfterMatch(
      IndexSearcher searcher,
      LeafReaderContext leaf,
      @Nullable Query filter,
      @Nullable DeepStreamMemory memory,
      boolean cachePointRanges,
      @Nullable Query matched)
      throws IOException {
    var query = unwrap(filter);
    if (query == null || query == matched || query instanceof MatchAllDocsQuery) {
      return ALL;
    }
    if (query instanceof MatchNoDocsQuery) {
      return NONE;
    }
    if (query instanceof BooleanQuery q) {
      return compound(searcher, leaf, q, memory, cachePointRanges, matched);
    }
    if (query instanceof IndexOrDocValuesQuery q) {
      if (q.getIndexQuery() instanceof PointRangeQuery
          || q.getIndexQuery() instanceof PointInSetQuery) {
        return iterator(searcher, leaf, q.getRandomAccessQuery());
      }
      return compileAfterMatch(
          searcher, leaf, q.getIndexQuery(), memory, cachePointRanges, matched);
    }
    if (query instanceof TermQuery || query instanceof FieldExistsQuery) {
      return iterator(searcher, leaf, query);
    }
    if (query instanceof TermInSetQuery terms) {
      if (memory != null && terms.getTermsCount() > MAX_TERM_ITERATORS) {
        return termSetMembership(searcher, leaf, terms, memory);
      }
      var clauses = new ArrayList<CandidateFilter>();
      var it = terms.getBytesRefIterator();
      for (BytesRef term; (term = it.next()) != null; ) {
        // The iterator reuses its BytesRef. Lucene's Term constructor takes an owned copy.
        // Each leaf retains that copy and its weight until the cursor closes.
        if (memory != null) {
          memory.reserve(512L + term.length);
        }
        clauses.add(iterator(searcher, leaf, new TermQuery(new Term(terms.getField(), term))));
      }
      return (docs, matches) -> {
        boolean[] scratch = new boolean[docs.length];
        Arrays.fill(matches, false);
        for (var clause : clauses) {
          clause.test(docs, scratch);
          for (int i = 0; i < docs.length; i++) {
            matches[i] |= scratch[i];
          }
        }
      };
    }
    if (query instanceof PointRangeQuery p) {
      return PointMembership.compile(
          leaf.reader(), p, searcher.getTimeout(), cachePointRanges ? memory : null);
    }
    if (query instanceof PointInSetQuery set) {
      return PointMembership.compile(
          leaf.reader(), set, searcher.getTimeout(), memory, cachePointRanges);
    }
    throw new IllegalArgumentException(
        "Streaming does not support candidate membership for " + query);
  }

  /** Keep one bit per document instead of retaining a Lucene weight for each term. */
  private static CandidateFilter termSetMembership(
      IndexSearcher searcher, LeafReaderContext leaf, TermInSetQuery query, DeepStreamMemory memory)
      throws IOException {
    if (leaf.reader().terms(query.getField()) == null) {
      return NONE;
    }
    int maxDoc = leaf.reader().maxDoc();
    memory.reserve(64L + Long.BYTES * (long) FixedBitSet.bits2words(maxDoc));
    var members = new FixedBitSet(maxDoc);
    visitTermSet(leaf.reader(), query, searcher.getTimeout(), null, members::set);
    return (docs, matches) -> {
      for (int i = 0; i < docs.length; i++) {
        matches[i] = members.get(docs[i]);
      }
    };
  }

  static void visitTermSet(
      LeafReader leaf,
      TermInSetQuery query,
      @Nullable QueryTimeout timeout,
      @Nullable KnnVectorValues requiredVectors,
      MatchingDocConsumer consumer)
      throws IOException {
    var terms = leaf.terms(query.getField());
    if (terms == null) {
      return;
    }
    var dictionary = terms.iterator();
    var requested = query.getBytesRefIterator();
    @Var PostingsEnum postings = null;
    @Var BytesRef indexed = null;
    int vectorCount = requiredVectors == null ? 0 : requiredVectors.size();
    int firstVectorDoc =
        requiredVectors == null || vectorCount == 0
            ? DocIdSetIterator.NO_MORE_DOCS
            : requiredVectors.ordToDoc(0);
    @Var int vectorOrdinal = 0;
    @Var int vectorDoc = firstVectorDoc;
    // The current vector is the first at or after any target from this boundary to vectorDoc.
    @Var int vectorPositionStart = 0;
    @Var int work = 0;
    for (BytesRef term; (term = requested.next()) != null; ) {
      if ((work++ & 255) == 0 && timeout != null && timeout.shouldExit()) {
        throw new DeadlineExceededException();
      }
      if (indexed == null || indexed.compareTo(term) < 0) {
        if (dictionary.seekCeil(term) == TermsEnum.SeekStatus.END) {
          break;
        }
        indexed = dictionary.term();
      }
      if (indexed.equals(term)) {
        postings = dictionary.postings(postings, PostingsEnum.NONE);
        int firstDoc = postings.nextDoc();
        if (requiredVectors != null && firstDoc < vectorPositionStart) {
          // The cached first vector answers this rewind even after the previous term exhausted the
          // leaf.
          if (firstDoc <= firstVectorDoc) {
            vectorOrdinal = 0;
            vectorDoc = firstVectorDoc;
            vectorPositionStart = 0;
          } else {
            // A positive floor implies a predecessor, including after the last vector.
            int previousOrdinal = vectorOrdinal - 1;
            int previousDoc = requiredVectors.ordToDoc(previousOrdinal);
            if (firstDoc > previousDoc) {
              vectorPositionStart = previousDoc + 1;
            } else {
              // Each ordinal step moves at least one doc ID. Bound the answer from both
              // known endpoints, then grow the search window from the start of that range.
              int low = Math.max(1, previousOrdinal - (previousDoc - firstDoc));
              int high = Math.min(previousOrdinal, firstDoc - firstVectorDoc);
              vectorOrdinal = seekVectorOrdinal(requiredVectors, low, high, firstDoc);
              vectorDoc =
                  vectorOrdinal == previousOrdinal
                      ? previousDoc
                      : requiredVectors.ordToDoc(vectorOrdinal);
              vectorPositionStart = firstDoc;
            }
          }
        }
        for (int doc = firstDoc; doc != DocIdSetIterator.NO_MORE_DOCS; ) {
          if ((work++ & 255) == 0 && timeout != null && timeout.shouldExit()) {
            throw new DeadlineExceededException();
          }
          if (requiredVectors != null) {
            if (vectorDoc < doc) {
              int nextOrdinal =
                  seekVectorOrdinal(requiredVectors, vectorOrdinal + 1, vectorCount, doc);
              // A longer seek proves the gap from its target. Read the actual predecessor
              // only if a later term starts before that known gap.
              vectorPositionStart = nextOrdinal == vectorOrdinal + 1 ? vectorDoc + 1 : doc;
              vectorOrdinal = nextOrdinal;
              vectorDoc =
                  vectorOrdinal < vectorCount
                      ? requiredVectors.ordToDoc(vectorOrdinal)
                      : DocIdSetIterator.NO_MORE_DOCS;
            }
            if (vectorDoc > doc) {
              // Jump over nonvector postings. Check time even when the iterators never meet.
              doc =
                  vectorDoc == DocIdSetIterator.NO_MORE_DOCS
                      ? vectorDoc
                      : postings.advance(vectorDoc);
              continue;
            }
          }
          consumer.accept(doc);
          doc = postings.nextDoc();
        }
      }
    }
  }

  // Return the first qualifying ordinal in [from, limit), or limit if none qualifies.
  private static int seekVectorOrdinal(KnnVectorValues vectors, int from, int limit, int doc) {
    @Var int low = from;
    @Var int high = from;
    @Var long step = 1;
    // Grow the search window from the current ordinal so small gaps stay cheap.
    while (high < limit && vectors.ordToDoc(high) < doc) {
      low = high + 1;
      high = (int) Math.min(limit, high + step);
      step *= 2;
    }
    while (low < high) {
      int mid = low + (high - low) / 2;
      if (vectors.ordToDoc(mid) < doc) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    return low;
  }

  private static CandidateFilter iterator(IndexSearcher searcher, LeafReaderContext leaf, Query q)
      throws IOException {
    var weight = searcher.rewrite(q).createWeight(searcher, ScoreMode.COMPLETE_NO_SCORES, 1);
    return (docs, matches) -> {
      var scorer = weight.scorer(leaf);
      Arrays.fill(matches, false);
      if (scorer == null) {
        return;
      }
      var twoPhase = scorer.twoPhaseIterator();
      var it = twoPhase == null ? scorer.iterator() : twoPhase.approximation();
      for (int i = 0; i < docs.length; i++) {
        if (it.docID() < docs[i]) {
          it.advance(docs[i]);
        }
        matches[i] = it.docID() == docs[i] && (twoPhase == null || twoPhase.matches());
      }
    };
  }

  private static CandidateFilter compound(
      IndexSearcher searcher,
      LeafReaderContext leaf,
      BooleanQuery q,
      @Nullable DeepStreamMemory memory,
      boolean cachePointRanges,
      @Nullable Query matched)
      throws IOException {
    record Clause(BooleanClause.Occur occur, CandidateFilter filter) {}

    // Each child retains a clause, a membership predicate and potentially a leaf-local weight.
    // Charge before constructing them; nested Boolean queries charge their own children.
    if (memory != null) {
      memory.reserve(512L * q.clauses().size());
    }
    List<Clause> clauses = new ArrayList<>(q.clauses().size());
    @Var boolean required = false;
    var timeout = searcher.getTimeout();
    for (var c : q) {
      if ((clauses.size() & 255) == 0 && timeout != null && timeout.shouldExit()) {
        throw new DeadlineExceededException();
      }
      clauses.add(
          new Clause(
              c.occur(),
              compileAfterMatch(searcher, leaf, c.query(), memory, cachePointRanges, matched)));
      required |= c.isRequired();
    }
    int minimum = Math.max(q.getMinimumNumberShouldMatch(), required ? 0 : 1);
    return (docs, matches) -> {
      boolean[] scratch = new boolean[docs.length];
      int[] should = new int[docs.length];
      Arrays.fill(matches, true);
      for (int clause = 0; clause < clauses.size(); clause++) {
        if ((clause & 255) == 0 && timeout != null && timeout.shouldExit()) {
          throw new DeadlineExceededException();
        }
        Clause c = clauses.get(clause);
        c.filter.test(docs, scratch);
        for (int i = 0; i < docs.length; i++) {
          switch (c.occur) {
            case MUST, FILTER -> matches[i] &= scratch[i];
            case MUST_NOT -> matches[i] &= !scratch[i];
            case SHOULD -> {
              if (scratch[i]) {
                should[i]++;
              }
            }
          }
        }
      }
      for (int i = 0; i < docs.length; i++) {
        matches[i] &= should[i] >= minimum;
      }
    };
  }
}
