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

package org.apache.doris.flink.sink.batch;

import org.apache.flink.api.common.time.Deadline;

import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.cfg.DorisReadOptions;
import org.apache.doris.flink.cfg.DorisTlsOptions;
import org.apache.doris.flink.exception.DorisBatchLoadException;
import org.apache.doris.flink.sink.BackendUtil;
import org.apache.doris.flink.sink.HttpTestUtil;
import org.apache.doris.flink.sink.TestUtil;
import org.apache.doris.flink.sink.writer.LabelGenerator;
import org.apache.doris.flink.sink.writer.LoadConstants;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.FixMethodOrder;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.rules.Timeout;
import org.junit.runners.MethodSorters;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.doris.flink.sink.batch.TestBatchBufferStream.mergeByteArrays;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class TestDorisBatchStreamLoad {

    private static final Logger LOG = LoggerFactory.getLogger(TestDorisBatchStreamLoad.class);

    private static final int MIB = 1024 * 1024;
    private MockedStatic<BackendUtil> backendUtilMockedStatic;

    @Rule public Timeout timeout = Timeout.seconds(30);

    @Rule public ExpectedException thrown = ExpectedException.none();

    @Before
    public void setUp() throws Exception {
        backendUtilMockedStatic = mockStatic(BackendUtil.class);
        backendUtilMockedStatic
                .when(() -> BackendUtil.getInstance(any(), any(), any()))
                .thenCallRealMethod();
        backendUtilMockedStatic.when(() -> BackendUtil.tryHttpConnection(any())).thenReturn(true);
        backendUtilMockedStatic
                .when(() -> BackendUtil.tryHttpConnection(any(), any()))
                .thenReturn(true);
    }

    @Test
    public void testInit() {
        DorisReadOptions readOptions = DorisReadOptions.builder().build();
        DorisExecutionOptions executionOptions = DorisExecutionOptions.builder().build();
        DorisOptions options =
                DorisOptions.builder()
                        .setFenodes("127.0.0.1:8030")
                        .setBenodes("127.0.0.1:9030")
                        .setTableIdentifier("a")
                        .build();

        thrown.expect(IllegalStateException.class);
        thrown.expectMessage("tableIdentifier input error");
        DorisBatchStreamLoad loader =
                new DorisBatchStreamLoad(
                        options, readOptions, executionOptions, new LabelGenerator("xx", false), 0);
    }

    @Test
    public void testTlsLoadUrl() {
        DorisOptions options =
                DorisOptions.builder()
                        .setFenodes("fe.example:8030")
                        .setBenodes("be.example:8040")
                        .setTableIdentifier("db.tbl")
                        .setTlsOptions(DorisTlsOptions.builder().setEnabled(true).build())
                        .build();
        DorisBatchStreamLoad loader =
                new DorisBatchStreamLoad(
                        options,
                        DorisReadOptions.defaults(),
                        DorisExecutionOptions.builder().build(),
                        new LabelGenerator("label", false),
                        0);
        try {
            Assert.assertEquals(
                    "https://be.example:8040/api/db/tbl/_stream_load", loader.getLoadUrl());
        } finally {
            loader.close();
        }
    }

    @Test
    public void testLoadFail() throws Exception {
        LOG.info("testLoadFail start");
        DorisReadOptions readOptions = DorisReadOptions.builder().build();
        DorisExecutionOptions executionOptions =
                DorisExecutionOptions.builder().setBufferFlushIntervalMs(1000).build();
        DorisOptions options =
                DorisOptions.builder()
                        .setFenodes("127.0.0.1:1")
                        .setBenodes("127.0.0.1:1")
                        .setTableIdentifier("db.tbl")
                        .build();

        DorisBatchStreamLoad loader =
                new DorisBatchStreamLoad(
                        options,
                        readOptions,
                        executionOptions,
                        new LabelGenerator("label", false),
                        0);
        TestUtil.waitUntilCondition(
                () -> loader.isLoadThreadAlive(),
                Deadline.fromNow(Duration.ofSeconds(10)),
                100L,
                "testLoadFail wait loader start failed.");
        Assert.assertTrue(loader.isLoadThreadAlive());
        BackendUtil backendUtil = mock(BackendUtil.class);
        HttpClientBuilder httpClientBuilder = mock(HttpClientBuilder.class);
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse response =
                HttpTestUtil.getResponse(HttpTestUtil.LABEL_EXIST_FINISHED_TABLE_RESPONSE, true);

        loader.setBackendUtil(backendUtil);
        loader.setHttpClientBuilder(httpClientBuilder);
        when(backendUtil.getAvailableBackend()).thenReturn("127.0.0.1:1");
        when(httpClientBuilder.build()).thenReturn(httpClient);
        when(httpClient.execute(any())).thenReturn(response);
        loader.writeRecord("db", "tbl", "1,data".getBytes());

        thrown.expect(Exception.class);
        thrown.expectMessage("stream load error");
        loader.checkpointFlush();
    }

    @Test
    public void testLoadError() throws Exception {
        LOG.info("testLoadError start");
        DorisReadOptions readOptions = DorisReadOptions.builder().build();
        DorisExecutionOptions executionOptions =
                DorisExecutionOptions.builder().setBufferFlushIntervalMs(1000).build();
        DorisOptions options =
                DorisOptions.builder()
                        .setFenodes("127.0.0.1:1")
                        .setBenodes("127.0.0.1:1")
                        .setTableIdentifier("db.tbl")
                        .build();

        DorisBatchStreamLoad loader =
                new DorisBatchStreamLoad(
                        options,
                        readOptions,
                        executionOptions,
                        new LabelGenerator("label", false),
                        0);

        TestUtil.waitUntilCondition(
                () -> loader.isLoadThreadAlive(),
                Deadline.fromNow(Duration.ofSeconds(10)),
                100L,
                "testLoadError wait loader start failed.");
        Assert.assertTrue(loader.isLoadThreadAlive());
        BackendUtil backendUtil = mock(BackendUtil.class);
        HttpClientBuilder httpClientBuilder = mock(HttpClientBuilder.class);
        CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
        CloseableHttpResponse response = HttpTestUtil.getResponse("server error 404", false);

        loader.setBackendUtil(backendUtil);
        loader.setHttpClientBuilder(httpClientBuilder);
        when(backendUtil.getAvailableBackend()).thenReturn("127.0.0.1:1");
        when(httpClientBuilder.build()).thenReturn(httpClient);
        when(httpClient.execute(any())).thenReturn(response);
        loader.writeRecord("db", "tbl", "1,data".getBytes());

        thrown.expect(Exception.class);
        thrown.expectMessage("stream load error");
        loader.checkpointFlush();
    }

    @Test
    public void testGroupCommitRetryShouldNotSetLabel() throws Exception {
        LOG.info("testGroupCommitRetryShouldNotSetLabel start");
        DorisReadOptions readOptions = DorisReadOptions.builder().build();
        Properties streamProperties = new Properties();
        streamProperties.setProperty(LoadConstants.GROUP_COMMIT, "sync_mode");
        DorisExecutionOptions executionOptions =
                DorisExecutionOptions.builder()
                        .setBufferFlushIntervalMs(1000)
                        .setMaxRetries(1)
                        .setStreamLoadProp(streamProperties)
                        .build();
        DorisOptions options =
                DorisOptions.builder()
                        .setFenodes("127.0.0.1:1")
                        .setBenodes("127.0.0.1:1")
                        .setTableIdentifier("db.tbl")
                        .build();

        DorisBatchStreamLoad loader =
                new DorisBatchStreamLoad(
                        options,
                        readOptions,
                        executionOptions,
                        new LabelGenerator("label", false),
                        0);

        try {
            TestUtil.waitUntilCondition(
                    () -> loader.isLoadThreadAlive(),
                    Deadline.fromNow(Duration.ofSeconds(10)),
                    100L,
                    "testGroupCommitRetryShouldNotSetLabel wait loader start failed.");
            Assert.assertTrue(loader.isLoadThreadAlive());

            BackendUtil backendUtil = mock(BackendUtil.class);
            HttpClientBuilder httpClientBuilder = mock(HttpClientBuilder.class);
            CloseableHttpClient httpClient = mock(CloseableHttpClient.class);
            CloseableHttpResponse failResponse =
                    HttpTestUtil.getResponse("server error 404", false);
            CloseableHttpResponse successResponse =
                    HttpTestUtil.getResponse(HttpTestUtil.PRE_COMMIT_TABLE_RESPONSE, true);
            ArgumentCaptor<HttpUriRequest> requestCaptor =
                    ArgumentCaptor.forClass(HttpUriRequest.class);

            loader.setBackendUtil(backendUtil);
            loader.setHttpClientBuilder(httpClientBuilder);
            when(backendUtil.getAvailableBackend(anyInt())).thenReturn("127.0.0.1:1");
            when(httpClientBuilder.build()).thenReturn(httpClient);
            when(httpClient.execute(requestCaptor.capture()))
                    .thenReturn(failResponse, successResponse);

            loader.writeRecord("db", "tbl", "1,data".getBytes(StandardCharsets.UTF_8));
            loader.checkpointFlush();

            List<HttpUriRequest> requests = requestCaptor.getAllValues();
            Assert.assertEquals(2, requests.size());
            Assert.assertNull(requests.get(0).getFirstHeader("label"));
            Assert.assertNull(requests.get(1).getFirstHeader("label"));
            Assert.assertNotNull(requests.get(0).getFirstHeader(LoadConstants.GROUP_COMMIT));
            Assert.assertNotNull(requests.get(1).getFirstHeader(LoadConstants.GROUP_COMMIT));
            Assert.assertEquals(
                    "sync_mode",
                    requests.get(0).getFirstHeader(LoadConstants.GROUP_COMMIT).getValue());
            Assert.assertEquals(
                    "sync_mode",
                    requests.get(1).getFirstHeader(LoadConstants.GROUP_COMMIT).getValue());
        } finally {
            loader.close();
        }
    }

    private DorisBatchStreamLoad newBatchLoader(int queueSize, CloseableHttpClient client)
            throws Exception {
        return newBatchLoader(queueSize, 36_000_000L, client);
    }

    private DorisBatchStreamLoad newBatchLoader(
            int queueSize, long flushIntervalMs, CloseableHttpClient client) throws Exception {
        DorisExecutionOptions executionOptions =
                DorisExecutionOptions.builder()
                        .setBatchMode(true)
                        .setBufferFlushIntervalMs(flushIntervalMs)
                        .setBufferFlushMaxBytes(10 * MIB)
                        .setBufferFlushMaxRows(10_000)
                        .setFlushQueueSize(queueSize)
                        .setMaxRetries(0)
                        .build();
        DorisOptions options =
                DorisOptions.builder().setFenodes("127.0.0.1:1").setBenodes("127.0.0.1:1").build();
        BackendUtil backend = mock(BackendUtil.class);
        when(backend.getAvailableBackend(anyInt())).thenReturn("127.0.0.1:1");
        HttpClientBuilder builder = mock(HttpClientBuilder.class);
        when(builder.build()).thenReturn(client);
        DorisBatchStreamLoad loader =
                new DorisBatchStreamLoad(
                        options,
                        DorisReadOptions.defaults(),
                        executionOptions,
                        new LabelGenerator("label", false),
                        0);
        loader.setBackendUtil(backend);
        loader.setHttpClientBuilder(builder);
        TestUtil.waitUntilCondition(
                loader::isLoadThreadAlive,
                Deadline.fromNow(Duration.ofSeconds(5)),
                10L,
                "Load thread did not start");
        return loader;
    }

    @Test
    public void testCachePressureFlushesOnlyLargestTable() throws Exception {
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        when(client.execute(any()))
                .thenAnswer(
                        i ->
                                HttpTestUtil.getResponse(
                                        HttpTestUtil.PRE_COMMIT_TABLE_RESPONSE, true));
        DorisBatchStreamLoad loader = newBatchLoader(2, client);
        try {
            byte[] row = new byte[7 * MIB];
            loader.writeRecord("db", "a", row);
            loader.writeRecord("db", "largest", new byte[9 * MIB]);
            loader.writeRecord("db", "b", row);
            loader.writeRecord("db", "c", new byte[7 * MIB - 1]);
            Assert.assertFalse(loader.intervalFlush());
            verify(client, times(0)).execute(any());

            loader.writeRecord("db", "tiny", new byte[2]);
            ArgumentCaptor<HttpUriRequest> request = ArgumentCaptor.forClass(HttpUriRequest.class);
            verify(client).execute(request.capture());
            Assert.assertEquals(
                    "/api/db/largest/_stream_load", request.getValue().getURI().getPath());

            loader.writeRecord("db", "tiny", new byte[1]);
            Assert.assertTrue(loader.checkpointFlush());
            verify(client, times(5)).execute(any());
        } finally {
            loader.close();
        }
    }

    @Test
    public void testCachePressureWithFullQueue() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CloseableHttpClient client = slowClient(started, release);
        DorisBatchStreamLoad loader = newBatchLoader(1, client);
        try {
            // Hit the row limit twice without consuming much of the byte budget.
            byte[] row = new byte[1];
            for (int i = 0; i < 10_000; i++) {
                loader.writeRecord("db", "slow", row);
            }
            Assert.assertTrue(started.await(5, TimeUnit.SECONDS));
            for (int i = 0; i < 10_000; i++) {
                loader.writeRecord("db", "queued", row);
            }
            loader.writeRecord("db", "a", new byte[8 * MIB]);
            loader.writeRecord("db", "b", new byte[7 * MIB]);
            writeWithBackpressure(
                    loader, new byte[5 * MIB], release, CachePressureWait.FLUSH_QUEUE_PUT);
            verify(client, times(3)).execute(any());
            Assert.assertTrue(loader.checkpointFlush());
            verify(client, times(5)).execute(any());
        } finally {
            release.countDown();
            loader.close();
        }
    }

    @Test
    public void testCacheLimitWithSufficientLoadInFlight() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CloseableHttpClient client = slowClient(started, release);
        DorisBatchStreamLoad loader = newBatchLoader(1, client);
        try {
            loader.writeRecord("db", "slow", new byte[10 * MIB]);
            Assert.assertTrue(started.await(5, TimeUnit.SECONDS));
            loader.writeRecord("db", "a", new byte[6 * MIB]);
            writeWithBackpressure(
                    loader, new byte[4 * MIB], release, CachePressureWait.CONDITION_AWAIT);
            loader.writeRecord("db", "a", new byte[1]);
            loader.writeRecord("db", "last", new byte[1]);
            Assert.assertTrue(loader.checkpointFlush());
            verify(client, times(3)).execute(any());
        } finally {
            release.countDown();
            loader.close();
        }
    }

    private CloseableHttpClient slowClient(CountDownLatch started, CountDownLatch release)
            throws Exception {
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        when(client.execute(any()))
                .thenAnswer(
                        i -> {
                            started.countDown();
                            if (!release.await(10, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Timed out waiting for release");
                            }
                            return HttpTestUtil.getResponse(
                                    HttpTestUtil.PRE_COMMIT_TABLE_RESPONSE, true);
                        });
        return client;
    }

    private enum CachePressureWait {
        CONDITION_AWAIT,
        FLUSH_QUEUE_PUT
    }

    private void writeWithBackpressure(
            DorisBatchStreamLoad loader,
            byte[] row,
            CountDownLatch release,
            CachePressureWait expectedWait)
            throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread writer = startWriter("last", row, loader, failure);
        try {
            awaitWriterCachePressureWait(writer, failure, expectedWait);
            release.countDown();
            joinOrInterrupt(writer, "test-cache-pressure-writer");
            assertNoFailure(failure, "test-cache-pressure-writer");
        } finally {
            release.countDown();
            stopThread(writer, "test-cache-pressure-writer");
        }
    }

    private Thread startWriter(
            String table,
            byte[] row,
            DorisBatchStreamLoad loader,
            AtomicReference<Throwable> failure) {
        Thread writer =
                new Thread(
                        () -> {
                            try {
                                loader.writeRecord("db", table, row);
                            } catch (Throwable t) {
                                failure.set(t);
                            }
                        },
                        "test-cache-pressure-writer");
        writer.start();
        return writer;
    }

    private void awaitWriterCachePressureWait(
            Thread writer, AtomicReference<Throwable> failure, CachePressureWait expectedWait)
            throws Exception {
        Deadline deadline = Deadline.fromNow(Duration.ofSeconds(5));
        while (deadline.hasTimeLeft()) {
            if (isWriterWaitingOnCachePressure(writer, expectedWait)) {
                return;
            }
            if (!writer.isAlive()) {
                break;
            }
            Thread.sleep(10L);
        }
        Assert.fail(
                "Writer did not enter expected cache-pressure wait "
                        + expectedWait
                        + ", failure: "
                        + failure.get()
                        + "\n"
                        + threadDiagnostics(writer));
    }

    private boolean isWriterWaitingOnCachePressure(Thread writer, CachePressureWait expectedWait) {
        if (!writer.isAlive()) {
            return false;
        }
        Thread.State state = writer.getState();
        StackTraceElement[] stack = writer.getStackTrace();
        if (expectedWait == CachePressureWait.CONDITION_AWAIT) {
            return state == Thread.State.TIMED_WAITING
                    && hasFrame(stack, "java.util.concurrent.locks.LockSupport", "parkNanos")
                    && hasClass(
                            stack,
                            "java.util.concurrent.locks.AbstractQueuedSynchronizer$ConditionObject")
                    && hasFrame(
                            stack,
                            "org.apache.doris.flink.sink.batch.DorisBatchStreamLoad",
                            "writeRecord")
                    && !hasFrame(stack, "java.util.concurrent.LinkedBlockingDeque", "put");
        }
        return state == Thread.State.WAITING
                && hasFrame(stack, "java.util.concurrent.LinkedBlockingDeque", "put")
                && hasFrame(
                        stack,
                        "org.apache.doris.flink.sink.batch.DorisBatchStreamLoad",
                        "putRecordToFlushQueue")
                && hasFrame(
                        stack,
                        "org.apache.doris.flink.sink.batch.DorisBatchStreamLoad",
                        "flushOnCachePressure")
                && hasFrame(
                        stack,
                        "org.apache.doris.flink.sink.batch.DorisBatchStreamLoad",
                        "writeRecord");
    }

    private boolean isIntervalFlushBlockedOnFullQueue(Thread intervalFlush) {
        if (!intervalFlush.isAlive() || intervalFlush.getState() != Thread.State.WAITING) {
            return false;
        }
        StackTraceElement[] stack = intervalFlush.getStackTrace();
        return hasFrame(stack, "java.util.concurrent.LinkedBlockingDeque", "put")
                && hasFrame(
                        stack,
                        "org.apache.doris.flink.sink.batch.DorisBatchStreamLoad",
                        "putRecordToFlushQueue");
    }

    private static boolean hasFrame(
            StackTraceElement[] stack, String className, String methodName) {
        for (StackTraceElement frame : stack) {
            if (className.equals(frame.getClassName())
                    && methodName.equals(frame.getMethodName())) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasClass(StackTraceElement[] stack, String className) {
        for (StackTraceElement frame : stack) {
            if (className.equals(frame.getClassName())) {
                return true;
            }
        }
        return false;
    }

    private String threadDiagnostics(Thread thread) {
        StringBuilder builder =
                new StringBuilder(thread.getName()).append(" state=").append(thread.getState());
        for (StackTraceElement frame : thread.getStackTrace()) {
            builder.append("\n  at ").append(frame);
        }
        return builder.toString();
    }

    private void assertNoFailure(AtomicReference<Throwable> failure, String threadName) {
        Throwable error = failure.get();
        if (error != null) {
            throw new AssertionError(threadName + " failed", error);
        }
    }

    private void joinOrInterrupt(Thread thread, String threadName) throws InterruptedException {
        if (thread == null) {
            return;
        }
        thread.join(5_000L);
        if (thread.isAlive()) {
            thread.interrupt();
            thread.join(5_000L);
        }
        Assert.assertFalse(
                threadName + " did not exit:\n" + threadDiagnostics(thread), thread.isAlive());
    }

    private void stopThread(Thread thread, String threadName) {
        if (thread == null || !thread.isAlive()) {
            return;
        }
        thread.interrupt();
        try {
            thread.join(5_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        Assert.assertFalse(
                threadName + " did not exit:\n" + threadDiagnostics(thread), thread.isAlive());
    }

    @Test
    public void testCachePressureNotBlockedByIntervalFlush() throws Exception {
        CountDownLatch firstLoadStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstLoad = new CountDownLatch(1);
        CountDownLatch secondLoadStarted = new CountDownLatch(1);
        CountDownLatch releaseSecondLoad = new CountDownLatch(1);
        CloseableHttpClient client =
                stalledClient(
                        firstLoadStarted, releaseFirstLoad, secondLoadStarted, releaseSecondLoad);
        DorisBatchStreamLoad loader = newBatchLoader(2, 1_000L, client);
        AtomicReference<Throwable> intervalFailure = new AtomicReference<>();
        Thread intervalFlush =
                new Thread(
                        () -> {
                            try {
                                loader.intervalFlush();
                            } catch (Throwable t) {
                                intervalFailure.set(t);
                            }
                        },
                        "test-interval-flush");
        AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        Thread writer = null;
        Throwable testFailure = null;
        try {
            // 7 tables x 4MiB stay below maxBlockedBytes = 10MiB * (2 + 1).
            byte[] row = new byte[4 * MIB];
            for (int i = 0; i < 7; i++) {
                loader.writeRecord("db", "tbl" + i, row);
            }
            // Make every buffer eligible for the 1s interval flush.
            Thread.sleep(800L);
            intervalFlush.start();
            Assert.assertTrue(firstLoadStarted.await(5, TimeUnit.SECONDS));
            TestUtil.waitUntilCondition(
                    () -> isIntervalFlushBlockedOnFullQueue(intervalFlush),
                    Deadline.fromNow(Duration.ofSeconds(5)),
                    10L,
                    "interval flush did not block on a full queue");

            writer = startWriter("tbl_last", row, loader, writerFailure);
            awaitWriterCachePressureWait(writer, writerFailure, CachePressureWait.CONDITION_AWAIT);
            releaseFirstLoad.countDown();
            joinOrInterrupt(writer, "test-cache-pressure-writer");
            assertNoFailure(writerFailure, "test-cache-pressure-writer");

            Assert.assertTrue(secondLoadStarted.await(5, TimeUnit.SECONDS));
            TestUtil.waitUntilCondition(
                    () -> isIntervalFlushBlockedOnFullQueue(intervalFlush),
                    Deadline.fromNow(Duration.ofSeconds(5)),
                    10L,
                    "interval flush should still be enqueueing buffers");
        } catch (Throwable t) {
            testFailure = t;
            throw t;
        } finally {
            releaseFirstLoad.countDown();
            releaseSecondLoad.countDown();
            try {
                joinOrInterrupt(writer, "test-cache-pressure-writer");
                joinOrInterrupt(intervalFlush, "test-interval-flush");
                assertNoFailure(writerFailure, "test-cache-pressure-writer");
                assertNoFailure(intervalFailure, "test-interval-flush");
            } catch (Throwable cleanupFailure) {
                if (testFailure != null) {
                    testFailure.addSuppressed(cleanupFailure);
                } else {
                    throw cleanupFailure;
                }
            } finally {
                loader.close();
            }
        }
    }

    private CloseableHttpClient stalledClient(
            CountDownLatch firstLoadStarted,
            CountDownLatch releaseFirstLoad,
            CountDownLatch secondLoadStarted,
            CountDownLatch releaseSecondLoad)
            throws Exception {
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        AtomicInteger calls = new AtomicInteger();
        when(client.execute(any()))
                .thenAnswer(
                        i -> {
                            int call = calls.incrementAndGet();
                            if (call == 1) {
                                firstLoadStarted.countDown();
                                if (!releaseFirstLoad.await(10, TimeUnit.SECONDS)) {
                                    throw new IllegalStateException(
                                            "Timed out waiting to release the first load");
                                }
                            } else if (call == 2) {
                                secondLoadStarted.countDown();
                                if (!releaseSecondLoad.await(10, TimeUnit.SECONDS)) {
                                    throw new IllegalStateException(
                                            "Timed out waiting to release the second load");
                                }
                            }
                            return HttpTestUtil.getResponse(
                                    HttpTestUtil.PRE_COMMIT_TABLE_RESPONSE, true);
                        });
        return client;
    }

    @Test
    public void testCachePressurePropagatesLoadFailure() throws Exception {
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        CloseableHttpResponse failure = HttpTestUtil.getResponse("server error", false);
        when(client.execute(any())).thenReturn(failure);
        DorisBatchStreamLoad loader = newBatchLoader(1, client);
        try {
            byte[] row = new byte[7 * MIB];
            loader.writeRecord("db", "a", row);
            loader.writeRecord("db", "b", row);
            thrown.expect(DorisBatchLoadException.class);
            thrown.expectMessage("stream load error");
            loader.writeRecord("db", "c", row);
        } finally {
            loader.close();
        }
    }

    @After
    public void after() {
        if (backendUtilMockedStatic != null) {
            backendUtilMockedStatic.close();
        }
    }

    @Test
    public void mergeBufferTest() {
        DorisReadOptions readOptions = DorisReadOptions.builder().build();
        DorisExecutionOptions executionOptions = DorisExecutionOptions.builder().build();
        DorisOptions options =
                DorisOptions.builder()
                        .setFenodes("127.0.0.1:8030")
                        .setBenodes("127.0.0.1:9030")
                        .setTableIdentifier("db.tbl")
                        .build();

        DorisBatchStreamLoad loader =
                new DorisBatchStreamLoad(
                        options, readOptions, executionOptions, new LabelGenerator("xx", false), 0);

        List<BatchRecordBuffer> bufferList = new ArrayList<>();
        BatchRecordBuffer recordBuffer =
                new BatchRecordBuffer("db", "tbl", "\n".getBytes(StandardCharsets.UTF_8), 0);
        recordBuffer.insert("doris,2".getBytes(StandardCharsets.UTF_8));
        recordBuffer.setLabelName("label2");
        BatchRecordBuffer buffer =
                new BatchRecordBuffer("db", "tbl", "\n".getBytes(StandardCharsets.UTF_8), 0);
        buffer.insert("doris,1".getBytes(StandardCharsets.UTF_8));
        buffer.setLabelName("label1");

        boolean flag = loader.mergeBuffer(bufferList, buffer);
        Assert.assertEquals(false, flag);

        bufferList.add(buffer);
        bufferList.add(recordBuffer);
        flag = loader.mergeBuffer(bufferList, buffer);
        Assert.assertEquals(true, flag);
        byte[] bytes = mergeByteArrays(buffer.getBuffer());
        Assert.assertArrayEquals(bytes, "doris,1\ndoris,2".getBytes(StandardCharsets.UTF_8));

        // multi table
        bufferList.clear();
        bufferList.add(buffer);
        BatchRecordBuffer recordBuffer2 =
                new BatchRecordBuffer("db", "tbl2", "\n".getBytes(StandardCharsets.UTF_8), 0);
        recordBuffer2.insert("doris,3".getBytes(StandardCharsets.UTF_8));
        recordBuffer2.setLabelName("label3");
        bufferList.add(recordBuffer2);
        flag = loader.mergeBuffer(bufferList, buffer);
        Assert.assertEquals(false, flag);
    }

    @Test
    public void mergeBufferNullDelimiterTest() {
        DorisReadOptions readOptions = DorisReadOptions.builder().build();
        Properties streamProperties = new Properties();
        streamProperties.setProperty(
                LoadConstants.FORMAT_KEY, LoadConstants.ARROW); // this makes lineDelimiter null
        DorisExecutionOptions executionOptions =
                DorisExecutionOptions.builder().setStreamLoadProp(streamProperties).build();
        DorisOptions options =
                DorisOptions.builder()
                        .setFenodes("127.0.0.1:8030")
                        .setBenodes("127.0.0.1:9030")
                        .setTableIdentifier("db.tbl")
                        .build();

        DorisBatchStreamLoad loader =
                new DorisBatchStreamLoad(
                        options, readOptions, executionOptions, new LabelGenerator("xx", false), 0);

        List<BatchRecordBuffer> bufferList = new ArrayList<>();
        BatchRecordBuffer recordBuffer = new BatchRecordBuffer("db", "tbl", null, 0);
        recordBuffer.insert("111".getBytes(StandardCharsets.UTF_8));
        recordBuffer.setLabelName("label2");
        BatchRecordBuffer buffer = new BatchRecordBuffer("db", "tbl", null, 0);
        buffer.insert("222".getBytes(StandardCharsets.UTF_8));
        buffer.setLabelName("label1");

        boolean flag = loader.mergeBuffer(bufferList, buffer);
        Assert.assertEquals(false, flag);

        bufferList.add(buffer);
        bufferList.add(recordBuffer);
        flag = loader.mergeBuffer(bufferList, buffer);
        Assert.assertEquals(true, flag);
        byte[] bytes = mergeByteArrays(buffer.getBuffer());
        Assert.assertArrayEquals(bytes, "222111".getBytes(StandardCharsets.UTF_8));

        // multi table
        bufferList.clear();
        bufferList.add(buffer);
        BatchRecordBuffer recordBuffer2 =
                new BatchRecordBuffer("db", "tbl2", "\n".getBytes(StandardCharsets.UTF_8), 0);
        recordBuffer2.insert("333".getBytes(StandardCharsets.UTF_8));
        recordBuffer2.setLabelName("label3");
        bufferList.add(recordBuffer2);
        flag = loader.mergeBuffer(bufferList, buffer);
        Assert.assertEquals(false, flag);
    }
}
