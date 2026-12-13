package com.xgen.mongot.index.lucene.query;

import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.query.ComputedFields;
import com.xgen.mongot.util.FieldPath;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import java.util.Optional;
import java.util.stream.IntStream;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.Term;
import org.apache.lucene.util.BytesRef;
import org.bson.BsonDocument;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;

/** Shared Lucene documents and lowercase token mapping for computed field tests. */
final class ComputedFieldFixtures {
  private ComputedFieldFixtures() {}

  private static final String SOURCE = FieldName.StaticField.STORED_SOURCE.getLuceneFieldName();

  static Document document(String state, String source) {
    var doc = new Document();
    doc.add(new StringField("state", state, Field.Store.NO));
    var raw =
        new RawBsonDocument(BsonDocument.parse(source), new BsonDocumentCodec())
            .getByteBuffer()
            .asNIO();
    byte[] bytes = new byte[raw.remaining()];
    raw.get(bytes);
    doc.add(new StoredField(SOURCE, bytes));
    return doc;
  }

  static Document tagged(Term scope, String state, int units) {
    var result = document(state, "{units:" + units + "}");
    result.add(new StringField(scope.field(), scope.text(), Field.Store.NO));
    return result;
  }

  static ComputedBinding tokenFields(String declarations) throws Exception {
    return tokenFields(ComputedFields.parse(RawBsonDocument.parse(declarations)));
  }

  static ComputedBinding tokenFields(ComputedFields fields) throws Exception {
    var definition = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
    definition.put(
        "mappings", BsonDocument.parse("{fields:{labels:{type:'token',normalizer:'lowercase'}}}"));
    return new ComputedBinding(fields, SearchIndexDefinition.fromBson(definition), true, true);
  }

  static SortedSetDocValuesField label(String value) {
    var field =
        FieldName.TypeField.TOKEN.getLuceneFieldName(FieldPath.parse("labels"), Optional.empty());
    return new SortedSetDocValuesField(field, new BytesRef(value));
  }

  static Document labels(String prefix, int count) {
    var doc = new Document();
    IntStream.range(0, count).forEach(i -> doc.add(label(prefix + i)));
    return doc;
  }
}
