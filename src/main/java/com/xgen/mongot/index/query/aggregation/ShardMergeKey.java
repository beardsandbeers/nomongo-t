package com.xgen.mongot.index.query.aggregation;

import java.util.List;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonNull;
import org.bson.BsonString;
import org.bson.BsonValue;

/** BSON expressions for comparing an indexed scalar in binary order under any MongoDB collation. */
public final class ShardMergeKey {
  private ShardMergeKey() {}

  private static final String ESCAPE = "\1";
  private static final String ENCODED_ESCAPE = "\1\2";
  private static final String ENCODED_NUL = "\1\1";

  /** A router compares field names as binary under every collation. */
  public static BsonDocument encodeHitString(BsonString term) {
    String name = term.getValue().replace(ESCAPE, ENCODED_ESCAPE).replace("\0", ENCODED_NUL);
    return new BsonDocument(name, BsonBoolean.TRUE);
  }

  /**
   * Wrap a value in a one-field document. MongoDB compares elements by canonical BSON type, then
   * field name (binary), then value. For strings the field name carries their indexed order. Other
   * types share the empty field name and retain their original ordering. The value also preserves
   * the original BSON for output. A missing input sorts with null, as in MongoDB scalar sort.
   */
  public static BsonDocument encode(BsonValue expression) {
    BsonString value = new BsonString("$$value");
    // Field names cannot contain NUL. The escapes preserve the order of every UTF-8 byte and
    // distinguish NUL from U+0001, including when either appears at the end of a string.
    BsonValue escaped = replace(replace(value, ESCAPE, ENCODED_ESCAPE), "\0", ENCODED_NUL);
    var name =
        new BsonDocument(
            "$cond",
            new BsonArray(
                List.of(
                    new BsonDocument(
                        "$eq",
                        new BsonArray(
                            List.of(new BsonDocument("$type", value), new BsonString("string")))),
                    escaped,
                    new BsonString(""))));
    var fields = new BsonArray(List.of(new BsonDocument("k", name).append("v", value)));
    var object = new BsonDocument("$arrayToObject", new BsonArray(List.of(fields)));
    var scalar = new BsonDocument("$ifNull", new BsonArray(List.of(expression, BsonNull.VALUE)));
    return new BsonDocument(
        "$let", new BsonDocument("vars", new BsonDocument("value", scalar)).append("in", object));
  }

  /** Apply binary ordering to each present positional key, preserving the grouping prefix. */
  public static BsonDocument encodeComponents(BsonValue input) {
    var fields = new BsonDocument("$objectToArray", input);
    var component =
        new BsonDocument("k", new BsonString("$$item.k"))
            .append("v", encode(new BsonString("$$item.v")));
    return new BsonDocument(
        "$arrayToObject",
        new BsonDocument(
            "$map",
            new BsonDocument("input", fields)
                .append("as", new BsonString("item"))
                .append("in", component)));
  }

  /** Extract the original scalar from an encoded key. */
  public static BsonDocument decode(BsonValue expression) {
    var entry = new BsonDocument("$first", new BsonDocument("$objectToArray", expression));
    return new BsonDocument(
        "$let",
        new BsonDocument("vars", new BsonDocument("entry", entry))
            .append("in", new BsonString("$$entry.v")));
  }

  private static BsonDocument replace(BsonValue input, String find, String replacement) {
    return new BsonDocument(
        "$replaceAll",
        new BsonDocument("input", input)
            .append("find", new BsonString(find))
            .append("replacement", new BsonString(replacement)));
  }
}
