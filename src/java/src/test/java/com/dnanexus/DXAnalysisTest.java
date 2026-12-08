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

import com.fasterxml.jackson.databind.JsonNode;

public class DXAnalysisTest {

    private static DXAnalysis.Describe describeFrom(String describeJson) throws IOException {
        return new DXAnalysis.Describe(DXJSON.safeTreeToValue(DXJSON.parseJson(describeJson),
                DXAnalysis.DescribeResponseHash.class), DXEnvironment.create());
    }

    @Test
    public void testAnalysisDescribePartialFieldsThrow() throws IOException {
        // Only the id is present. These getters throw IllegalStateException for a missing field.
        DXAnalysis.Describe describe =
                describeFrom("{\"id\": \"analysis-000000000000000000000000\"}");

        try {
            describe.getCreationDate();
            Assert.fail("Expected retrieving creation date to fail");
        } catch (IllegalStateException e) {
            Assert.assertEquals(
                    "creation time is not accessible because it was not retrieved with the describe call",
                    e.getMessage());
        }
        try {
            describe.getModifiedDate();
            Assert.fail("Expected retrieving modification date to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getProject();
            Assert.fail("Expected retrieving project to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getProperties();
            Assert.fail("Expected retrieving properties to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getTags();
            Assert.fail("Expected retrieving tags to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getRootExecution();
            Assert.fail("Expected retrieving root execution to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getWorkspace();
            Assert.fail("Expected retrieving workspace to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getInput(JsonNode.class);
            Assert.fail("Expected retrieving input to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getOriginalInput(JsonNode.class);
            Assert.fail("Expected retrieving original input to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getRunInput(JsonNode.class);
            Assert.fail("Expected retrieving run input to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getOutput(JsonNode.class);
            Assert.fail("Expected retrieving output to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getTotalPrice();
            Assert.fail("Expected retrieving total price to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.isWorkspaceDestructionDelayed();
            Assert.fail("Expected retrieving delayWorkspaceDestruction to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
    }

    @Test
    public void testAnalysisDescribePartialNullableGettersReturnNull() throws IOException {
        // Only the id is present. null is a legitimate value for these getters, so they must keep
        // returning null for a missing field rather than throwing (unlike the getters checked in
        // testAnalysisDescribePartialFieldsThrow).
        DXAnalysis.Describe describe =
                describeFrom("{\"id\": \"analysis-000000000000000000000000\"}");

        Assert.assertEquals("analysis-000000000000000000000000", describe.getId());
        Assert.assertNull(describe.getName());
        Assert.assertNull(describe.getFolder());
        Assert.assertNull(describe.getBillTo());
        Assert.assertNull(describe.getLaunchedBy());
        Assert.assertNull(describe.getExecutableName());
        Assert.assertNull(describe.getState());
        Assert.assertNull(describe.getAnalysis());
        Assert.assertNull(describe.getStage());
        Assert.assertNull(describe.getParentJob());
        Assert.assertNull(describe.getParentAnalysis());

        // A requested field is read normally.
        describe = describeFrom(
                "{\"id\": \"analysis-000000000000000000000000\", \"state\": \"done\"}");
        Assert.assertEquals(AnalysisState.DONE, describe.getState());
    }
}
