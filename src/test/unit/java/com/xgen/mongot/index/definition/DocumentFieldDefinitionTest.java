package com.xgen.mongot.index.definition;

import static com.xgen.testing.BsonDeserializationTestSuite.fromDocument;
import static com.xgen.testing.BsonSerializationTestSuite.load;

import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.testing.BsonDeserializationTestSuite;
import com.xgen.testing.BsonSerializationTestSuite;
import com.xgen.testing.TestUtils;
import com.xgen.testing.mongot.index.definition.DateFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.DocumentFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.FieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.GeoFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.NumericFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.StringFieldDefinitionBuilder;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Suite;

@RunWith(Suite.class)
@Suite.SuiteClasses(
    value = {
      DocumentFieldDefinitionTest.DeserializationTest.class,
      DocumentFieldDefinitionTest.SerializationTest.class,
      DocumentFieldDefinitionTest.DefinitionTest.class,
    })
public class DocumentFieldDefinitionTest {

  @RunWith(Parameterized.class)
  public static class DeserializationTest {

    private static final String SUITE_NAME = "document-deserialization";
    private static final BsonDeserializationTestSuite<DocumentFieldDefinition> TEST_SUITE =
        fromDocument(DefinitionTests.RESOURCES_PATH, SUITE_NAME, DocumentFieldDefinition::fromBson);

    private final BsonDeserializationTestSuite.TestSpecWrapper<DocumentFieldDefinition> testSpec;

    public DeserializationTest(
        BsonDeserializationTestSuite.TestSpecWrapper<DocumentFieldDefinition> testSpec) {
      this.testSpec = testSpec;
    }

    /** Test data. */
    @Parameterized.Parameters(name = "{0}")
    public static Iterable<BsonDeserializationTestSuite.TestSpecWrapper<DocumentFieldDefinition>>
        data() {
      return TEST_SUITE.withExamples(
          empty(),
          explicitDynamic(),
          explicitEmptyFields(),
          explicitPopulatedFields(),
          explicitEmptyArray());
    }

    @Test
    public void runTest() throws Exception {
      TEST_SUITE.runTest(this.testSpec);
    }

    private static BsonDeserializationTestSuite.ValidSpec<DocumentFieldDefinition> empty() {
      return BsonDeserializationTestSuite.TestSpec.valid(
          "empty", DocumentFieldDefinitionBuilder.builder().build());
    }

    private static BsonDeserializationTestSuite.ValidSpec<DocumentFieldDefinition>
        explicitDynamic() {
      return BsonDeserializationTestSuite.TestSpec.valid(
          "explicit dynamic", DocumentFieldDefinitionBuilder.builder().dynamic(false).build());
    }

    private static BsonDeserializationTestSuite.ValidSpec<DocumentFieldDefinition>
        explicitEmptyFields() {
      return BsonDeserializationTestSuite.TestSpec.valid(
          "explicit empty fields", DocumentFieldDefinitionBuilder.builder().build());
    }

    private static BsonDeserializationTestSuite.ValidSpec<DocumentFieldDefinition>
        explicitPopulatedFields() {
      return BsonDeserializationTestSuite.TestSpec.valid(
          "explicit populated fields",
          DocumentFieldDefinitionBuilder.builder()
              .field(
                  "a",
                  FieldDefinitionBuilder.builder()
                      .string(StringFieldDefinitionBuilder.builder().build())
                      .build())
              .field(
                  "b",
                  FieldDefinitionBuilder.builder()
                      .date(DateFieldDefinitionBuilder.builder().build())
                      .geo(GeoFieldDefinitionBuilder.builder().build())
                      .build())
              .build());
    }

    private static BsonDeserializationTestSuite.ValidSpec<DocumentFieldDefinition>
        explicitEmptyArray() {
      return BsonDeserializationTestSuite.TestSpec.valid(
          "explicit field mapped to empty array",
          DocumentFieldDefinitionBuilder.builder()
              .field("a", FieldDefinitionBuilder.builder().build())
              .build());
    }
  }

  @RunWith(Parameterized.class)
  public static class SerializationTest {

    private static final String SUITE_NAME = "document-serialization";
    private static final BsonSerializationTestSuite<DocumentFieldDefinition> TEST_SUITE =
        load(DefinitionTests.RESOURCES_PATH, SUITE_NAME, DocumentFieldDefinition::fieldTypeToBson);

    private final BsonSerializationTestSuite.TestSpec<DocumentFieldDefinition> testSpec;

    public SerializationTest(
        BsonSerializationTestSuite.TestSpec<DocumentFieldDefinition> testSpec) {
      this.testSpec = testSpec;
    }

    /** Test data. */
    @Parameterized.Parameters(name = "{0}")
    public static Iterable<BsonSerializationTestSuite.TestSpec<DocumentFieldDefinition>> data() {
      return Arrays.asList(simple(), populatedFields());
    }

    @Test
    public void runTest() throws Exception {
      TEST_SUITE.runTest(this.testSpec);
    }

    private static BsonSerializationTestSuite.TestSpec<DocumentFieldDefinition> simple() {
      return BsonSerializationTestSuite.TestSpec.create(
          "simple", DocumentFieldDefinitionBuilder.builder().dynamic(false).build());
    }

    private static BsonSerializationTestSuite.TestSpec<DocumentFieldDefinition> populatedFields() {
      return BsonSerializationTestSuite.TestSpec.create(
          "populated fields",
          DocumentFieldDefinitionBuilder.builder()
              .field(
                  "a",
                  FieldDefinitionBuilder.builder()
                      .string(StringFieldDefinitionBuilder.builder().build())
                      .build())
              .field(
                  "b",
                  FieldDefinitionBuilder.builder()
                      .date(DateFieldDefinitionBuilder.builder().build())
                      .geo(GeoFieldDefinitionBuilder.builder().build())
                      .build())
              .build());
    }
  }

  public static class DefinitionTest {

    @Test
    public void forNewGeneration_exactDoubleFacetPaths_preservePhysicalLayout() throws Exception {
      var index = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
      var mappings =
          BsonDocument.parse("{fields:{a:{type:'document',fields:{b:{type:'numberFacet'}}}}}");
      index.put("mappings", mappings);
      var original = SearchIndexDefinition.fromBson(index).forNewGeneration();
      mappings.put("exactDoubleFacetPaths", BsonArray.parse("[{path:'a.b'}]"));
      var replay = SearchIndexDefinition.fromBson(index).forNewGeneration();

      Assert.assertEquals(
          SearchIndexDefinition.MappingVersion.LEGACY, original.getMappingVersion());
      Assert.assertEquals(original.getMappingVersion(), replay.getMappingVersion());
      Assert.assertTrue(replay.carriesBsonPathSyntax());
    }

    @Test
    public void fromBson_exactDoubleFacetPaths_roundTripWithTheirScopes() throws Exception {
      var index = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
      index.put(
          "mappings",
          BsonDocument.parse(
              """
              {fields:{'items.a':{type:'numberFacet'},items:{type:'embeddedDocuments',fields:{
                 a:{type:'number'}}}},
               exactDoubleFacetPaths:[{path:'items.a',embeddedRoot:'items'},{path:'items.a'}]}
              """));

      var parsed = SearchIndexDefinition.fromBson(index);
      var encoded = parsed.toBson().getDocument("mappings");

      Assert.assertTrue(parsed.carriesBsonPathSyntax());
      Assert.assertEquals(
          BsonArray.parse("[{path:'items.a'},{path:'items.a',embeddedRoot:'items'}]"),
          encoded.getArray("exactDoubleFacetPaths"));
      Assert.assertFalse(encoded.containsKey("roundedDoublePaths"));
      Assert.assertEquals(
          parsed.getMappings(), SearchIndexDefinition.fromBson(parsed.toBson()).getMappings());
    }

    @Test
    public void fromBson_emptyNumericPaths_requiresAnUnshadowedStaticLegacyColumn() {
      for (String mapping :
          List.of(
              "{dynamic:true,fields:{'a.b':{type:'numberFacet'}}}",
              "{fields:{'a.b':{type:'number'}}}",
              "{fields:{'a.b':{type:'numberFacet'},a:{type:'document',fields:{b:{type:'number'}}}}}",
              "{fields:{a:{type:'embeddedDocuments',fields:{b:{type:'numberFacet'}}}}}",
              "{fields:{a:{type:'token'}}}")) {
        var raw = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
        var mappings = BsonDocument.parse(mapping);
        mappings.put("emptyNumericPaths", BsonArray.parse("[{path:'a.b'}]"));
        raw.put("mappings", mappings);
        Assert.assertThrows(
            mapping, BsonParseException.class, () -> SearchIndexDefinition.fromBson(raw));
      }
    }

    @Test
    public void fromBson_multiColumnFacetPaths_requiresAStaticDottedRootNumber() throws Exception {
      for (String mapping :
          List.of(
              "{dynamic:true,fields:{'a.b':{type:'numberFacet'}}}",
              "{fields:{a:{type:'document',dynamic:true,fields:{b:{type:'numberFacet'}}}}}",
              "{fields:{a:{type:'document',fields:{b:{type:'numberFacet'}}},"
                  + "c:{type:'document',dynamic:true}}}",
              "{fields:{a:{type:'document',fields:{b:{type:'numberFacet'}}},"
                  + "items:{type:'embeddedDocuments',fields:{c:{type:'document',dynamic:true}}}}}",
              "{fields:{ab:{type:'numberFacet'}}}",
              "{fields:{'a.b':{type:'token'}}}",
              "{fields:{a:{type:'embeddedDocuments',fields:{b:{type:'number'}}}}}")) {
        var raw = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
        var mappings = BsonDocument.parse(mapping);
        String path = mapping.contains("ab:") ? "ab" : "a.b";
        mappings.put("multiColumnFacetPaths", BsonArray.parse("[{path:'" + path + "'}]"));
        raw.put("mappings", mappings);
        Assert.assertThrows(
            mapping, BsonParseException.class, () -> SearchIndexDefinition.fromBson(raw));
      }
      var scoped = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
      scoped.put(
          "mappings",
          BsonDocument.parse(
              "{fields:{'a.b':{type:'number'}},"
                  + "multiColumnFacetPaths:[{path:'a.b',embeddedRoot:'a'}]}"));
      Assert.assertThrows(BsonParseException.class, () -> SearchIndexDefinition.fromBson(scoped));

      var raw = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
      raw.put(
          "mappings",
          BsonDocument.parse(
              "{fields:{a:{type:'document',fields:{b:{type:'number'}}}},"
                  + "multiColumnFacetPaths:[{path:'a.b'}]}"));
      var index = SearchIndexDefinition.fromBson(raw);
      Assert.assertEquals(
          BsonArray.parse("[{path:'a.b'}]"),
          index.toBson().getDocument("mappings").getArray("multiColumnFacetPaths"));
      Assert.assertEquals(
          index.getMappings(), SearchIndexDefinition.fromBson(index.toBson()).getMappings());
    }

    @Test
    public void roundedDoubleReplayPathsRoundTripWithTheirScopes() throws Exception {
      var raw = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
      var mappings =
          BsonDocument.parse(
              """
              {fields:{'items.a':{type:'numberFacet'},items:{type:'embeddedDocuments',fields:{
                a:{type:'number',indexIntegers:false}}}},
               roundedDoublePaths:[{path:'items.a',embeddedRoot:'items'},{path:'items.a'}]}
              """);
      raw.put("mappings", mappings);
      var index = SearchIndexDefinition.fromBson(raw);
      Assert.assertTrue(index.carriesBsonPathSyntax());
      var encoded = index.toBson().getDocument("mappings");
      Assert.assertEquals(
          BsonArray.parse("[{path:'items.a'},{path:'items.a',embeddedRoot:'items'}]"),
          encoded.getArray("roundedDoublePaths"));
      Assert.assertEquals(
          index.getMappings(), SearchIndexDefinition.fromBson(index.toBson()).getMappings());
    }

    @Test
    public void fromBson_facetComparison_requiresConsistentStaticRootPolicy() {
      for (String mapping :
          List.of(
              "{fields:{v:{type:'numberFacet',facetComparison:'bson'}}}",
              "{dynamic:true,fields:{'a.b':{type:'numberFacet',facetComparison:'bson'}}}",
              "{fields:{a:{type:'embeddedDocuments',fields:{b:{type:'numberFacet',facetComparison:'bson'}}}}}",
              "{fields:{'a.b':{type:'numberFacet',facetComparison:'bson'},a:{type:'document',"
                  + "fields:{b:{type:'numberFacet',facetComparison:'mappedWithDoubleRounding'}}}}}")) {
        var index = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
        index.put("mappings", BsonDocument.parse(mapping));
        Assert.assertThrows(
            mapping, BsonParseException.class, () -> SearchIndexDefinition.fromBson(index));
      }
    }

    @Test
    public void fromBson_numericReplayPaths_requireStaticMappedDoublesInScope() {
      for (String mappings :
          List.of(
              "{fields:{a:{type:'string'}},roundedDoublePaths:[{path:'a'}]}",
              "{fields:{a:{type:'number',representation:'int64'}},roundedDoublePaths:[{path:'a'}]}",
              "{fields:{a:{type:'number'}},roundedDoublePaths:[{path:'a'},{path:'a'}]}",
              "{fields:{a:{type:'embeddedDocuments',fields:{b:{type:'number'}}}},roundedDoublePaths:[{path:'a.b'}]}",
              "{fields:{'a.b':{type:'number'}},roundedDoublePaths:[{path:'a.b',embeddedRoot:'a'}]}",
              "{fields:{a:{type:'number'},b:{type:'document',dynamic:true}},roundedDoublePaths:[{path:'a'}]}",
              "{fields:{a:{type:'document',fields:{b:{type:'number'}},roundedDoublePaths:[{path:'a.b'}]}}}")) {
        for (String property : List.of("roundedDoublePaths", "exactDoubleFacetPaths")) {
          var index = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
          var invalid = mappings.replace("roundedDoublePaths", property);
          index.put("mappings", BsonDocument.parse(invalid));
          Assert.assertThrows(
              invalid, BsonParseException.class, () -> SearchIndexDefinition.fromBson(index));
        }
      }
    }

    @Test
    public void fromBson_conflictingDoubleFacetPolicies_rejectsSameScope() {
      var index = SearchIndexDefinitionBuilder.VALID_INDEX.toBson();
      index.put(
          "mappings",
          BsonDocument.parse(
              "{fields:{'a.b':{type:'numberFacet'}},roundedDoublePaths:[{path:'a.b'}],"
                  + "exactDoubleFacetPaths:[{path:'a.b'}]}"));

      Assert.assertThrows(BsonParseException.class, () -> SearchIndexDefinition.fromBson(index));
    }

    @Test
    public void testGetType() {
      DocumentFieldDefinition definition = DocumentFieldDefinitionBuilder.builder().build();
      Assert.assertEquals(FieldTypeDefinition.Type.DOCUMENT, definition.getType());
    }

    @Test
    public void testIsDynamic() {
      DocumentFieldDefinition definition =
          DocumentFieldDefinitionBuilder.builder().dynamic(true).build();
      Assert.assertEquals(definition.dynamic(), new DynamicDefinition.Boolean(true));
    }

    @Test
    public void testGetFields() {
      FieldDefinition a =
          FieldDefinitionBuilder.builder()
              .date(DateFieldDefinitionBuilder.builder().build())
              .document(DocumentFieldDefinitionBuilder.builder().dynamic(true).build())
              .number(NumericFieldDefinitionBuilder.builder().buildNumberField())
              .string(
                  StringFieldDefinitionBuilder.builder()
                      .analyzerName("foo")
                      .searchAnalyzerName("bar")
                      .ignoreAbove(13)
                      .build())
              .build();

      FieldDefinition b =
          FieldDefinitionBuilder.builder()
              .document(DocumentFieldDefinitionBuilder.builder().dynamic(true).build())
              .build();

      DocumentFieldDefinition definition =
          DocumentFieldDefinitionBuilder.builder().field("a", a).field("b", b).build();

      Assert.assertEquals("a", Optional.of(a), definition.getField("a"));
      Assert.assertEquals("b", Optional.of(b), definition.getField("b"));
      Assert.assertEquals("c", Optional.empty(), definition.getField("c"));

      var fields = Map.ofEntries(Map.entry("a", a), Map.entry("b", b));
      Assert.assertEquals("fields", fields, definition.fields());
    }

    @Test
    public void testContainsSearchAutoEmbedField() {
      FieldDefinition autoEmbed =
          FieldDefinitionBuilder.builder()
              .searchAutoEmbed(new SearchAutoEmbedFieldDefinition("voyage-3-large"))
              .build();
      FieldDefinition nestedAutoEmbed =
          FieldDefinitionBuilder.builder()
              .searchAutoEmbed(new SearchAutoEmbedFieldDefinition("voyage-3-large"))
              .build();
      FieldDefinition plain =
          FieldDefinitionBuilder.builder()
              .date(DateFieldDefinitionBuilder.builder().build())
              .build();

      DocumentFieldDefinition topLevel =
          DocumentFieldDefinitionBuilder.builder().field("content", autoEmbed).build();
      Assert.assertTrue("top-level auto-embed", topLevel.containsSearchAutoEmbedField());

      DocumentFieldDefinition nested =
          DocumentFieldDefinitionBuilder.builder()
              .field(
                  "parent",
                  FieldDefinitionBuilder.builder()
                      .document(
                          DocumentFieldDefinitionBuilder.builder()
                              .field("content", nestedAutoEmbed)
                              .build())
                      .build())
              .build();
      Assert.assertTrue("auto-embed nested under document", nested.containsSearchAutoEmbedField());

      DocumentFieldDefinition without =
          DocumentFieldDefinitionBuilder.builder()
              .field("title", plain)
              .field(
                  "parent",
                  FieldDefinitionBuilder.builder()
                      .document(
                          DocumentFieldDefinitionBuilder.builder().field("title", plain).build())
                      .build())
              .build();
      Assert.assertFalse("no auto-embed anywhere", without.containsSearchAutoEmbedField());
    }

    @Test
    public void testEquals() {
      TestUtils.assertEqualityGroups(
          () -> DocumentFieldDefinitionBuilder.builder().dynamic(false).build(),
          () -> DocumentFieldDefinitionBuilder.builder().dynamic(true).build(),
          () ->
              DocumentFieldDefinitionBuilder.builder()
                  .field(
                      "field",
                      FieldDefinitionBuilder.builder()
                          .date(DateFieldDefinitionBuilder.builder().build())
                          .build())
                  .build(),
          () ->
              DocumentFieldDefinitionBuilder.builder()
                  .field(
                      "field",
                      FieldDefinitionBuilder.builder()
                          .geo(GeoFieldDefinitionBuilder.builder().build())
                          .build())
                  .build());
    }
  }
}
