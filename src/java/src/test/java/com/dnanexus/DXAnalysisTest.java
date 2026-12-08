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

public class DXAnalysisTest {

    private static DXAnalysis.Describe describeFrom(String describeJson) throws IOException {
        return new DXAnalysis.Describe(DXJSON.safeTreeToValue(DXJSON.parseJson(describeJson),
                DXAnalysis.DescribeResponseHash.class), DXEnvironment.create());
    }

    @Test
    public void testAnalysisDescribePartialFieldsThrow() throws IOException {
        DXAnalysis.Describe describe =
                describeFrom("{\"id\": \"analysis-000000000000000000000000\"}");

        try {
            describe.getCreationDate();
            Assert.fail("Expected retrieving creation date to fail");
        } catch (IllegalStateException e) {
            // Expected
        }
        try {
            describe.getProject();
            Assert.fail("Expected retrieving project to fail");
        } catch (IllegalStateException e) {
            // Expected
        }

        // Getters that return null for a missing field are unchanged.
        Assert.assertNull(describe.getState());
        Assert.assertNull(describe.getName());

        describe = describeFrom(
                "{\"id\": \"analysis-000000000000000000000000\", \"state\": \"done\"}");
        Assert.assertEquals(AnalysisState.DONE, describe.getState());
    }
}
