package com.xgen.mongot.index.lucene.query;

import java.io.IOException;
import java.util.List;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FilterSortedSetDocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.util.BytesRef;

/** Counts token column work across every consumer of this leaf. */
final class CountingTokenReader extends FilterLeafReader {
  int opens;
  int lookups;
  int visits;
  int postings;
  int dictionaries;
  int seeks;
  private boolean failNextSeek;
  private final List<String> tokenFields;

  CountingTokenReader(LeafReader reader) {
    this(reader, List.of());
  }

  CountingTokenReader(LeafReader reader, String tokenField) {
    this(reader, List.of(tokenField));
  }

  CountingTokenReader(LeafReader reader, List<String> tokenFields) {
    super(reader);
    this.tokenFields = tokenFields;
  }

  record Work(int opens, int lookups, int visits, int postings, int dictionaries, int seeks) {}

  Work snapshot() {
    return new Work(
        this.opens, this.lookups, this.visits, this.postings, this.dictionaries, this.seeks);
  }

  void failNextSeek() {
    this.failNextSeek = true;
  }

  @Override
  public Terms terms(String field) throws IOException {
    var terms = super.terms(field);
    if (terms == null || (!this.tokenFields.isEmpty() && !this.tokenFields.contains(field))) {
      return terms;
    }
    return new FilterTerms(terms) {
      @Override
      public TermsEnum iterator() throws IOException {
        CountingTokenReader.this.dictionaries++;
        return new FilterTermsEnum(super.iterator()) {
          @Override
          public boolean seekExact(BytesRef term) throws IOException {
            CountingTokenReader.this.seeks++;
            boolean found = super.seekExact(term);
            if (CountingTokenReader.this.failNextSeek) {
              CountingTokenReader.this.failNextSeek = false;
              throw new IOException("failed after token seek");
            }
            return found;
          }

          @Override
          public PostingsEnum postings(PostingsEnum reuse, int flags) throws IOException {
            CountingTokenReader.this.postings++;
            return super.postings(reuse, flags);
          }
        };
      }
    };
  }

  @Override
  public SortedSetDocValues getSortedSetDocValues(String field) throws IOException {
    this.opens++;
    var values = super.getSortedSetDocValues(field);
    if (values == null) {
      return null;
    }
    return new FilterSortedSetDocValues(values) {
      @Override
      public long lookupTerm(BytesRef term) throws IOException {
        CountingTokenReader.this.lookups++;
        return super.lookupTerm(term);
      }

      @Override
      public long nextOrd() throws IOException {
        CountingTokenReader.this.visits++;
        return super.nextOrd();
      }
    };
  }

  @Override
  public CacheHelper getCoreCacheHelper() {
    return null;
  }

  @Override
  public CacheHelper getReaderCacheHelper() {
    return null;
  }
}
