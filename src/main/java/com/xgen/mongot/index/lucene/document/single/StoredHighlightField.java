package com.xgen.mongot.index.lucene.document.single;

import com.xgen.mongot.index.lucene.field.FieldName;
import java.io.IOException;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.CachingTokenFilter;
import org.apache.lucene.analysis.TokenFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.OffsetAttribute;
import org.apache.lucene.analysis.tokenattributes.PositionIncrementAttribute;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.IndexOptions;
import org.jetbrains.annotations.Nullable;

/** Supplies highlight offsets when only some occurrences of a scored field can be stored. */
final class StoredHighlightField {
  private static final FieldType HIGHLIGHT_TYPE = highlightType();

  private static FieldType highlightType() {
    var type = new FieldType();
    type.setTokenized(true);
    type.setStored(true);
    type.setOmitNorms(true);
    type.setIndexOptions(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS_AND_OFFSETS);
    // Multi-term queries need per-document terms to restrict offsets to the matching terms.
    type.setStoreTermVectors(true);
    type.freeze();
    return type;
  }

  private final String physical;
  private final String value;
  private @Nullable CachingTokenFilter cache;

  private StoredHighlightField(String physical, String value) {
    this.physical = physical;
    this.value = value;
  }

  private TokenStream tokens(Analyzer analyzer) {
    if (this.cache == null) {
      this.cache = new CachingTokenFilter(analyzer.tokenStream(this.physical, this.value));
    }
    return this.cache;
  }

  static void add(
      AbstractDocumentWrapper document,
      String physical,
      String value,
      FieldType scoredType,
      boolean eligibleForStorage) {
    // Lucene requests streams while indexing. Materializing them while building the BSON block
    // would leave the analyzer's reusable token stream open across unrelated fields.
    var streams = new StoredHighlightField(physical, value);
    document.put(
        new Field(physical, value, scoredType) {
          @Override
          public TokenStream tokenStream(Analyzer analyzer, TokenStream reuse) {
            return streams.tokens(analyzer);
          }
        });
    String projection = FieldName.storedHighlightField(physical);
    if (value.isEmpty() || !eligibleForStorage) {
      // Write the marker immediately before its empty slot. Older readers still see the
      // same sequence of stored strings and the same offset stream.
      document.put(
          new StoredField(
              FieldName.highlightStorageMarker(projection), eligibleForStorage ? 1 : 0));
    }
    document.put(
        new Field(projection, eligibleForStorage ? value : "", HIGHLIGHT_TYPE) {
          @Override
          public TokenStream tokenStream(Analyzer analyzer, TokenStream reuse) {
            TokenStream tokens = streams.tokens(analyzer);
            return eligibleForStorage ? tokens : new OmittedValue(tokens);
          }
        });
  }

  /** The empty stored value contributes no text or searchable terms, but occupies its positions. */
  private static final class OmittedValue extends TokenFilter {
    private final PositionIncrementAttribute positions =
        addAttribute(PositionIncrementAttribute.class);
    private final OffsetAttribute offsets = addAttribute(OffsetAttribute.class);
    private int skipped;

    private OmittedValue(TokenStream input) {
      super(input);
    }

    @Override
    public void reset() throws IOException {
      super.reset();
      this.skipped = 0;
    }

    @Override
    public boolean incrementToken() throws IOException {
      while (this.input.incrementToken()) {
        this.skipped = Math.addExact(this.skipped, this.positions.getPositionIncrement());
      }
      return false;
    }

    @Override
    public void end() throws IOException {
      super.end();
      this.positions.setPositionIncrement(
          Math.addExact(this.skipped, this.positions.getPositionIncrement()));
      this.offsets.setOffset(0, 0);
    }
  }
}
