// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.flink.sink;

import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.sink.copy.HttpPostBuilder;
import org.apache.http.HttpHeaders;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.entity.StringEntity;
import org.junit.Assert;
import org.junit.Test;

public class HttpAuthBuilderTest {

    private static final String EXPECTED_AUTH_HEADER = "Basic cm9vdDo=";

    @Test
    public void testPutBuilderUsesEmptyPasswordWhenUnset() throws Exception {
        DorisOptions options = optionsWithoutPassword();
        HttpPut put =
                new HttpPutBuilder()
                        .setUrl("http://127.0.0.1:8030/api/db/t/_stream_load")
                        .setEmptyEntity()
                        .baseAuth(options.getUsername(), options.getPassword())
                        .build();

        Assert.assertEquals(
                EXPECTED_AUTH_HEADER,
                put.getFirstHeader(HttpHeaders.AUTHORIZATION).getValue());
    }

    @Test
    public void testPostBuilderUsesEmptyPasswordWhenUnset() throws Exception {
        DorisOptions options = optionsWithoutPassword();
        HttpPost post =
                new HttpPostBuilder()
                        .setUrl("http://127.0.0.1:8030/api/db/t/_stream_load")
                        .setEntity(new StringEntity(""))
                        .baseAuth(options.getUsername(), options.getPassword())
                        .build();

        Assert.assertEquals(
                EXPECTED_AUTH_HEADER,
                post.getFirstHeader(HttpHeaders.AUTHORIZATION).getValue());
    }

    private DorisOptions optionsWithoutPassword() {
        return DorisOptions.builder()
                .setFenodes("127.0.0.1:8030")
                .setUsername("root")
                .build();
    }
}
