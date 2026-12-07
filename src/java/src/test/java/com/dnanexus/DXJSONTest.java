// Copyright (C) 2013-2016 DNAnexus, Inc.
//
// This file is part of dx-toolkit (DNAnexus platform client libraries).
//
//   Licensed under the Apache License, Version 2.0 (the "License"); you may
//   not use this file except in compliance with the License. You may obtain a
//   copy of the License at
//
//       http://www.apache.org/licenses/LICENSE-2.0
//
//   Unless required by applicable law or agreed to in writing, software
//   distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
//   WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
//   License for the specific language governing permissions and limitations
//   under the License.

package com.dnanexus;

import java.io.IOException;
import java.util.List;

import org.junit.Assert;
import org.junit.Test;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MappingJsonFactory;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;

public class DXJSONTest {

    // Classes deliberately without @JsonIgnoreProperties, standing in for a
    // caller's own class.
    public static class Simple {
        public String id;
        public int count;
    }

    public static class Inner {
        public String id;
    }

    public static class Outer {
        public String id;
        public Inner inner;
        public List<Inner> items;
    }

    public static class CreatorBased {
        private final String id;

        @JsonCreator
        public CreatorBased(@JsonProperty("id") String id) {
            this.id = id;
        }

        public String getId() {
            return id;
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Annotated {
        public String id;
    }

    private static JsonNode json(String s) throws IOException {
        return DXJSON.parseJson(s);
    }

    private static void assertCause(RuntimeException e, Class<? extends Throwable> expected) {
        Assert.assertNotNull("Expected a wrapped cause", e.getCause());
        Assert.assertTrue("Unexpected cause: " + e.getCause(), expected.isInstance(e.getCause()));
    }

    // safeTreeToValue: strict behavior must stay unchanged

    @Test
    public void safeTreeToValueRejectsUnknownTopLevelProperty() throws IOException {
        try {
            DXJSON.safeTreeToValue(json("{\"id\":\"x\",\"extra\":1}"), Simple.class);
            Assert.fail("Expected unknown property to be rejected");
        } catch (RuntimeException e) {
            assertCause(e, UnrecognizedPropertyException.class);
        }
    }

    @Test
    public void safeTreeToValueRejectsUnknownNestedProperty() throws IOException {
        try {
            DXJSON.safeTreeToValue(json("{\"id\":\"o\",\"inner\":{\"id\":\"i\",\"extra\":1}}"),
                    Outer.class);
            Assert.fail("Expected unknown nested property to be rejected");
        } catch (RuntimeException e) {
            assertCause(e, UnrecognizedPropertyException.class);
        }
    }

    @Test
    public void safeTreeToValueHonorsIgnoreUnknownAnnotation() throws IOException {
        Annotated a = DXJSON.safeTreeToValue(json("{\"id\":\"x\",\"extra\":1}"), Annotated.class);
        Assert.assertEquals("x", a.id);
    }

    // safeTreeToValueIgnoreUnknown

    @Test
    public void ignoreUnknownSkipsUnknownTopLevelProperties() throws IOException {
        Simple s = DXJSON.safeTreeToValueIgnoreUnknown(
                json("{\"id\":\"x\",\"count\":3,\"readOnly\":false,\"extra\":{\"deep\":[1,{\"k\":null}]}}"),
                Simple.class);
        Assert.assertEquals("x", s.id);
        Assert.assertEquals(3, s.count);
    }

    @Test
    public void ignoreUnknownSkipsUnknownNestedProperties() throws IOException {
        Outer o = DXJSON.safeTreeToValueIgnoreUnknown(
                json("{\"id\":\"o\",\"inner\":{\"id\":\"i\",\"extra\":1},"
                        + "\"items\":[{\"id\":\"a\",\"extra\":1},{\"id\":\"b\",\"other\":[2]}]}"),
                Outer.class);
        Assert.assertEquals("o", o.id);
        Assert.assertEquals("i", o.inner.id);
        Assert.assertEquals(2, o.items.size());
        Assert.assertEquals("a", o.items.get(0).id);
        Assert.assertEquals("b", o.items.get(1).id);
    }

    @Test
    public void ignoreUnknownWorksWithJsonCreator() throws IOException {
        CreatorBased c = DXJSON.safeTreeToValueIgnoreUnknown(json("{\"id\":\"c\",\"extra\":\"x\"}"),
                CreatorBased.class);
        Assert.assertEquals("c", c.getId());
    }

    @Test
    public void ignoreUnknownStillRejectsTypeMismatch() throws IOException {
        try {
            DXJSON.safeTreeToValueIgnoreUnknown(json("{\"count\":\"not-a-number\"}"), Simple.class);
            Assert.fail("Expected type mismatch on a known property to be rejected");
        } catch (RuntimeException e) {
            assertCause(e, InvalidFormatException.class);
        }
    }

    @Test
    public void testJsonObjects() throws IOException {
        ObjectNode actual1 = DXJSON.getObjectBuilder().build();
        ObjectNode expected1 = new MappingJsonFactory().createParser("{}").readValueAsTree();

        Assert.assertEquals(expected1, actual1);
        Assert.assertEquals(expected1.toString(), "{}");

        ObjectNode actual2 = DXJSON.getObjectBuilder().put("key1", "a-string").put("key2", 12321).build();
        ObjectNode expected2 = new MappingJsonFactory().createParser("{\"key1\": \"a-string\", \"key2\": 12321}")
                .readValueAsTree();

        Assert.assertEquals(expected2, actual2);
    }

    @Test
    public void testJsonArrays() {
        ArrayNode actual1 = DXJSON.getArrayBuilder().add("Foo").addAllStrings(ImmutableList.of("Bar", "Baz")).build();
        List<JsonNode> jsonNodeList1 = Lists.newArrayList(actual1);
        Assert.assertEquals(3, jsonNodeList1.size());
        Assert.assertEquals("\"Foo\"", jsonNodeList1.get(0).toString());
        Assert.assertEquals("\"Bar\"", jsonNodeList1.get(1).toString());
        Assert.assertEquals("\"Baz\"", jsonNodeList1.get(2).toString());

        ArrayNode actual2 = DXJSON.getArrayBuilder().build();
        List<JsonNode> jsonNodeList2 = Lists.newArrayList(actual2);
        Assert.assertEquals(0, jsonNodeList2.size());
    }

}
