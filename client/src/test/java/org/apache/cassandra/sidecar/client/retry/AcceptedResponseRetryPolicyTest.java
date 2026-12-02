/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.sidecar.client.retry;

import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.cassandra.sidecar.client.HttpResponse;
import org.apache.cassandra.sidecar.common.request.Request;

import static io.netty.handler.codec.http.HttpResponseStatus.ACCEPTED;
import static io.netty.handler.codec.http.HttpResponseStatus.CONFLICT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Fail.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link AcceptedResponseRetryPolicy}
 */
class AcceptedResponseRetryPolicyTest
{
    Request mockRequest;
    HttpResponse mockResponse;
    RetryPolicy mockDelegate;

    @BeforeEach
    void setup()
    {
        mockRequest = mock(Request.class);
        mockResponse = mock(HttpResponse.class);
        mockDelegate = mock(RetryPolicy.class);
    }

    @Test
    void testCompletesWithAcceptedStatusCode()
    {
        when(mockResponse.statusCode()).thenReturn(ACCEPTED.code());

        CompletableFuture<HttpResponse> future = new CompletableFuture<>();
        new AcceptedResponseRetryPolicy(mockDelegate).onResponse(future, mockRequest, mockResponse, null, 1, false,
                                                                 (attempts, retryDelayMillis) -> fail("Should never retry"));

        assertThat(future).isCompletedWithValue(mockResponse);
        verify(mockDelegate, never()).onResponse(any(), any(), any(), any(), anyInt(), anyBoolean(), any());
    }

    @Test
    void testDelegatesOtherStatusCodes()
    {
        when(mockResponse.statusCode()).thenReturn(CONFLICT.code());
        RetryAction retryAction = (attempts, retryDelayMillis) -> fail("Should never retry");

        CompletableFuture<HttpResponse> future = new CompletableFuture<>();
        new AcceptedResponseRetryPolicy(mockDelegate).onResponse(future, mockRequest, mockResponse, null, 2, true,
                                                                 retryAction);

        assertThat(future).isNotDone();
        verify(mockDelegate).onResponse(future, mockRequest, mockResponse, null, 2, true, retryAction);
    }

    @Test
    void testDelegatesWhenResponseIsNull()
    {
        RuntimeException failure = new RuntimeException("connection refused");
        RetryAction retryAction = (attempts, retryDelayMillis) -> fail("Should never retry");

        CompletableFuture<HttpResponse> future = new CompletableFuture<>();
        new AcceptedResponseRetryPolicy(mockDelegate).onResponse(future, mockRequest, null, failure, 1, false,
                                                                 retryAction);

        verify(mockDelegate).onResponse(future, mockRequest, null, failure, 1, false, retryAction);
    }
}
