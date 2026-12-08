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

import org.junit.Assert;
import org.junit.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Offline tests of findExecutions describe-option handling. These tests never issue API calls.
 */
public class DXSearchExecutionsDescribeTest {

    private static final ObjectMapper mapper = new ObjectMapper();

    /**
     * Pins the current behavior of the no-argument includeDescribeOutput().
     */
    @Test
    public void testIncludeDescribeOutputNoArgUnchanged() throws IOException {
        Assert.assertEquals(
                DXJSON.parseJson("{\"describe\": true}"),
                mapper.valueToTree(DXSearch.findExecutions().includeDescribeOutput()
                        .buildRequestHash()));
        Assert.assertEquals(
                DXJSON.parseJson("{\"class\": \"job\", \"describe\": true}"),
                mapper.valueToTree(DXSearch.findExecutions().withClassJob()
                        .includeDescribeOutput().buildRequestHash()));

        try {
            DXSearch.findExecutions().includeDescribeOutput().includeDescribeOutput();
            Assert.fail("Expected double setting of includeDescribeOutput to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
    }

    /**
     * Tests the request hash produced by includeDescribeOutput with DescribeOptions.
     */
    @Test
    @SuppressWarnings("deprecation") // withIo is deprecated but still supported
    public void testIncludeDescribeOutputWithOptions() throws IOException {
        Assert.assertEquals(DXJSON.parseJson("{\"describe\": {}}"),
                mapper.valueToTree(DXSearch.findExecutions()
                        .includeDescribeOutput(DXExecution.DescribeOptions.get())
                        .buildRequestHash()));
        Assert.assertEquals(
                DXJSON.parseJson("{\"describe\": {\"fields\": {\"id\": true, \"name\": true, \"state\": true}}}"),
                mapper.valueToTree(DXSearch.findExecutions()
                        .includeDescribeOutput(
                                DXExecution.DescribeOptions.get().withCustomFields("id", "name",
                                        "state"))
                        .buildRequestHash()));
        Assert.assertEquals(DXJSON.parseJson("{\"describe\": {\"io\": false}}"),
                mapper.valueToTree(DXSearch.findExecutions()
                        .includeDescribeOutput(DXExecution.DescribeOptions.get().withIo(false))
                        .buildRequestHash()));
        Assert.assertEquals(
                DXJSON.parseJson("{\"describe\": {\"defaultFields\": true, \"fields\": {\"runInput\": true}}}"),
                mapper.valueToTree(DXSearch.findExecutions()
                        .includeDescribeOutput(
                                DXExecution.DescribeOptions.get().withDefaultFields(true)
                                        .withCustomFields("runInput"))
                        .buildRequestHash()));
        Assert.assertEquals(
                DXJSON.parseJson("{\"class\": \"job\", \"describe\": {\"fields\": {\"function\": true}}}"),
                mapper.valueToTree(DXSearch.findExecutions().withClassJob()
                        .includeDescribeOutput(
                                DXExecution.DescribeOptions.get().withCustomFields("function"))
                        .buildRequestHash()));
        Assert.assertEquals(
                DXJSON.parseJson("{\"class\": \"analysis\", \"describe\": {\"fields\": {\"name\": true, \"state\": true}}}"),
                mapper.valueToTree(DXSearch.findExecutions().withClassAnalysis()
                        .includeDescribeOutput(
                                DXExecution.DescribeOptions.get().withCustomFields("name",
                                        "state"))
                        .buildRequestHash()));
    }

    /**
     * Tests that describe output cannot be specified twice and that null options are rejected.
     */
    @Test
    @SuppressWarnings("deprecation") // withIo is deprecated but still supported
    public void testIncludeDescribeOutputTwiceFails() {
        try {
            DXSearch.findExecutions().includeDescribeOutput()
                    .includeDescribeOutput(DXExecution.DescribeOptions.get());
            Assert.fail("Expected no-arg followed by options to fail");
        } catch (IllegalStateException e) {
            // Expected
        }

        try {
            DXSearch.findExecutions().includeDescribeOutput(DXExecution.DescribeOptions.get())
                    .includeDescribeOutput();
            Assert.fail("Expected options followed by no-arg to fail");
        } catch (IllegalStateException e) {
            // Expected
        }

        try {
            DXSearch.findExecutions()
                    .includeDescribeOutput(DXExecution.DescribeOptions.get().withIo(false))
                    .includeDescribeOutput(DXExecution.DescribeOptions.get());
            Assert.fail("Expected options followed by options to fail");
        } catch (IllegalStateException e) {
            // Expected
        }

        try {
            DXSearch.findExecutions().includeDescribeOutput((DXExecution.DescribeOptions) null);
            Assert.fail("Expected null options to fail");
        } catch (NullPointerException e) {
            // Expected
        }
    }
}
