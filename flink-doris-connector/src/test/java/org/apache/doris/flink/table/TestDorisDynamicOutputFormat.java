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
package org.apache.doris.flink.table;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.cfg.DorisReadOptions;
import org.apache.doris.flink.cfg.GenericDorisSinkFunction;
import org.apache.doris.flink.exception.StreamLoadException;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.ExceptionUtils;
import org.apache.http.HttpEntity;
import org.apache.http.util.EntityUtils;
import org.apache.log4j.Logger;
import org.apache.log4j.PatternLayout;
import org.apache.log4j.WriterAppender;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Properties;
import java.util.Scanner;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TestDorisDynamicOutputFormat {
    private final StringWriter loadLog = new StringWriter();
    private final WriterAppender appender = new WriterAppender(new PatternLayout("[%t] %m%n"), loadLog);
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final BlockingQueue<String> requests = new LinkedBlockingQueue<>();
    private final BlockingQueue<String> replies = new LinkedBlockingQueue<>();
    private final Properties properties = new Properties();
    private final DorisExecutionOptions.Builder execution = DorisExecutionOptions.builder()
            .setStreamLoadProp(properties).setBatchIntervalMs(0L).setMaxRetries(0);
    private HttpServer server;
    private volatile Headers headers;
    private DorisDynamicOutputFormat<Object> output;

    @Before
    public void start() throws IOException {
        properties.setProperty("format", "json");
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(executor);
        int port = server.getAddress().getPort();
        server.createContext("/", exchange -> {
            String response;
            if ("PUT".equals(exchange.getRequestMethod())) {
                headers = exchange.getRequestHeaders();
                requests.add(new Scanner(exchange.getRequestBody(), "UTF-8").useDelimiter("\\A").next());
                try {
                    response = "{\"Status\":\"" + replies.poll(10, TimeUnit.SECONDS) + "\"}";
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    exchange.close();
                    return;
                }
            } else if (exchange.getRequestURI().getPath().endsWith("_schema")) {
                response = "{\"status\":200,\"keysType\":\"UNIQUE_KEYS\"}";
            } else {
                response = "{\"backends\":[{\"ip\":\"127.0.0.1\",\"http_port\":" + port + ",\"is_alive\":true}]}";
            }
            byte[] bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        Logger.getLogger(DorisStreamLoad.class).addAppender(appender);
    }

    private void open() throws IOException {
        DorisOptions options = new DorisOptions("127.0.0.1:" + server.getAddress().getPort(), "test", "", "db.tbl");
        output = new DorisDynamicOutputFormat<>(options, DorisReadOptions.defaults(), execution.build(),
                new LogicalType[]{new VarCharType()}, new String[]{"text"});
        output.open(3, 4);
    }

    private void assertLoadLog(String trigger) {
        String label = headers.getFirst("label");
        assertTrue(label.matches("flink_connector_[0-9a-f]{32}"));
        assertTrue(loadLog.toString(), loadLog.toString().contains(
                "[doris-async-streamload-3-thread-1] stream load started for " + label
                        + " on host 127.0.0.1:" + server.getAddress().getPort() + ", table=db.tbl, trigger=" + trigger));
    }

    @After
    public void stop() throws IOException {
        try {
            replies.add("Success");
            replies.add("Success");
            if (output != null) {
                output.close();
            }
        } finally {
            Logger.getLogger(DorisStreamLoad.class).removeAppender(appender);
            appender.close();
            if (server != null) {
                server.stop(0);
            }
            executor.shutdownNow();
        }
    }

    @Test
    public void defaultJsonUsesLines() {
        Properties defaults = DorisExecutionOptions.defaults().getStreamLoadProp();
        assertEquals("true", defaults.getProperty("read_json_by_line"));
        assertNull(defaults.getProperty("strip_outer_array"));
    }

    @Test
    public void closeWritesJsonLinesDespiteConflictingFlags() throws Exception {
        properties.setProperty("strip_outer_array", "true");
        properties.setProperty("read_json_by_line", "false");
        open();
        output.writeRecord("{\"id\":1}");
        output.writeRecord("{\"id\":2}");
        replies.add("Success");
        output.close();
        assertEquals("{\"id\":1}\n{\"id\":2}", requests.remove());
        assertEquals("true", headers.getFirst("read_json_by_line"));
        assertNull(headers.getFirst("strip_outer_array"));
        assertLoadLog("CLOSE");
    }

    @Test
    public void rowDataEscapesNewlinesAndPreservesNulls() throws Exception {
        open();
        output.writeRecord(GenericRowData.of(StringData.fromString("a\nb")));
        output.writeRecord(new GenericRowData(1));
        replies.add("Success");
        output.flush();
        assertEquals("{\"text\":\"a\\nb\"}\n{\"text\":null}", requests.remove());
        assertEquals("true", headers.getFirst("read_json_by_line"));
    }

    @Test
    public void csvRetainsItsDelimiter() throws Exception {
        properties.setProperty("format", "csv");
        properties.setProperty("line_delimiter", "|");
        open();
        output.writeRecord(GenericRowData.of(StringData.fromString("a")));
        output.writeRecord(new GenericRowData(1));
        replies.add("Success");
        output.flush();
        assertEquals("a|\\N", requests.remove());
        assertNull(headers.getFirst("read_json_by_line"));
    }

    @Test
    public void batchBodyIsRepeatableWithEmptyRowsAndMultibyteDelimiter() throws Exception {
        HttpEntity entity = DorisDynamicOutputFormat.createBatchEntity(
                Arrays.asList(new byte[0], "中文".getBytes(StandardCharsets.UTF_8), new byte[0]), "。");
        byte[] expected = "。中文。".getBytes(StandardCharsets.UTF_8);
        assertTrue(entity.isRepeatable());
        assertEquals(expected.length, entity.getContentLength());
        assertArrayEquals(expected, EntityUtils.toByteArray(entity));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        entity.writeTo(out);
        assertArrayEquals(expected, out.toByteArray());
        assertArrayEquals(expected, EntityUtils.toByteArray(entity));
    }

    @Test
    public void rowDataAndStringUseTheSameSerializedByteThreshold() throws Exception {
        String first = "{\"text\":\"中\\n\"}";
        String second = "{\"text\":\"😀\"}";
        String body = first + "\n" + second;
        // The rows are 16 and 15 UTF-8 bytes. Only Content-Length includes the newline.
        execution.setMaxBatchBytes(31L);
        open();
        replies.add("Success");
        output.writeRecord(GenericRowData.of(StringData.fromString("中\n")));
        output.writeRecord(GenericRowData.of(StringData.fromString("😀")));
        assertEquals(body, requests.poll(5, TimeUnit.SECONDS));
        assertEquals("32", headers.getFirst("Content-Length"));
        assertLoadLog("BATCH_BYTES");

        replies.add("Success");
        output.writeRecord(first);
        output.writeRecord(second);
        assertEquals(body, requests.poll(5, TimeUnit.SECONDS));
        assertEquals("32", headers.getFirst("Content-Length"));
        assertLoadLog("BATCH_BYTES");
    }

    @Test
    public void csvRetriesWithEscapedDelimitersAndDeleteSigns() throws Exception {
        properties.setProperty("format", "csv");
        properties.setProperty("escape_delimiters", "true");
        properties.setProperty("column_separator", "\\x01");
        properties.setProperty("line_delimiter", "\\x02\\x03");
        // Include column separators and delete signs in the 10-byte and 4-byte rows.
        execution.setMaxRetries(1).setEnableDelete(true).setMaxBatchBytes(14L);
        open();
        output.writeRecord(GenericRowData.of(StringData.fromString("中文\nx")));
        GenericRowData deleted = new GenericRowData(1);
        deleted.setRowKind(RowKind.DELETE);
        output.writeRecord(deleted);
        replies.add("Fail");
        replies.add("Success");
        output.close();
        String body = "中文\nx\u00010\u0002\u0003\\N\u00011";
        assertEquals(body, requests.remove());
        assertEquals(body, requests.remove());
        assertEquals(String.valueOf(body.getBytes(StandardCharsets.UTF_8).length), headers.getFirst("Content-Length"));
        assertLoadLog("BATCH_BYTES");
    }

    @Test
    public void buffersNextBatchWhileLoadingAndWaitsForBothOnCheckpoint() throws Exception {
        execution.setBatchSize(2);
        open();
        Future<?> writes = write("{\"id\":1}", "{\"id\":2}", "{\"id\":3}");
        assertEquals("{\"id\":1}\n{\"id\":2}", requests.poll(5, TimeUnit.SECONDS));
        assertLoadLog("BATCH_SIZE");
        writes.get(2, TimeUnit.SECONDS);
        Future<?> checkpoint = checkpoint();
        assertNull(requests.poll(200, TimeUnit.MILLISECONDS));
        replies.add("Success");
        assertEquals("{\"id\":3}", requests.poll(5, TimeUnit.SECONDS));
        assertLoadLog("CHECKPOINT");
        assertBlocked(checkpoint);
        replies.add("Publish Timeout");
        checkpoint.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void checkpointWaitsEvenWhenCurrentBatchIsEmpty() throws Exception {
        execution.setMaxBatchBytes(5L);
        open();
        // The legacy byte threshold excludes row delimiters.
        Future<?> write = write("{}", "{}", "{}");
        assertEquals("{}\n{}\n{}", requests.poll(5, TimeUnit.SECONDS));
        assertLoadLog("BATCH_BYTES");
        write.get(2, TimeUnit.SECONDS);
        Future<?> checkpoint = checkpoint();
        assertBlocked(checkpoint);
        replies.add("Success");
        checkpoint.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void fullSecondBatchAppliesBackpressureUntilFirstLoadFinishes() throws Exception {
        execution.setBatchSize(1);
        open();
        output.writeRecord("{\"id\":1}");
        assertEquals("{\"id\":1}", requests.poll(5, TimeUnit.SECONDS));
        Future<?> second = write("{\"id\":2}");
        assertBlocked(second);
        assertNull(requests.poll());
        replies.add("Success");
        second.get(5, TimeUnit.SECONDS);
        assertEquals("{\"id\":2}", requests.poll(5, TimeUnit.SECONDS));
        replies.add("Success");
        output.close();
    }

    @Test
    public void failedLoadPreventsCheckpointAndLaterWrites() throws Exception {
        execution.setBatchSize(2).setMaxRetries(1);
        open();
        replies.add("Fail");
        replies.add("Fail");
        output.writeRecord("{}");
        output.writeRecord("{}");
        try {
            new GenericDorisSinkFunction<>(output).snapshotState(null);
            fail("Checkpoint accepted a failed load");
        } catch (IOException expected) {
            assertTrue(ExceptionUtils.findThrowable(expected, StreamLoadException.class).isPresent());
        }
        try {
            output.writeRecord("{}");
            fail("Accepted another record after a failed load");
        } catch (IOException expected) {
            assertEquals(2, requests.size());
        }
        try {
            output.close();
            fail("Close ignored the failed load");
        } catch (RuntimeException expected) {
            assertTrue(ExceptionUtils.findThrowable(expected, StreamLoadException.class).isPresent());
        } finally {
            output = null;
        }
    }

    @Test
    public void intervalSkipsPendingLoadAndFlushesBufferedRowsOnNextTick() throws Exception {
        execution.setBatchIntervalMs(30L);
        open();
        output.writeRecord("{\"id\":1}");
        assertEquals("{\"id\":1}", requests.poll(5, TimeUnit.SECONDS));
        output.writeRecord("{\"id\":2}");
        // The tick must return before the server acknowledges the first request.
        executor.submit(output::flushOnInterval).get(2, TimeUnit.SECONDS);
        assertNull(requests.poll());
        write("{\"id\":3}").get(2, TimeUnit.SECONDS);
        replies.add("Success");
        assertEquals("{\"id\":2}\n{\"id\":3}", requests.poll(5, TimeUnit.SECONDS));
        assertLoadLog("INTERVAL");
        replies.add("Success");
        output.close();
        assertTrue(requests.isEmpty());
    }

    @Test
    public void timerRetriesTheSameBody() throws Exception {
        execution.setMaxRetries(1).setBatchIntervalMs(20L);
        open();
        replies.add("Fail");
        replies.add("Success");
        output.writeRecord("{\"name\":\"北京\"}");
        assertEquals("{\"name\":\"北京\"}", requests.poll(5, TimeUnit.SECONDS));
        assertLoadLog("INTERVAL");
        output.flush();
        assertEquals("{\"name\":\"北京\"}", requests.remove());
        assertLoadLog("INTERVAL");
    }

    private Future<?> write(String... records) {
        return executor.submit(() -> {
            for (String record : records) {
                output.writeRecord(record);
            }
            return null;
        });
    }

    private Future<?> checkpoint() {
        return executor.submit(() -> {
            new GenericDorisSinkFunction<>(output).snapshotState(null);
            return null;
        });
    }

    private void assertBlocked(Future<?> future) throws Exception {
        try {
            future.get(200, TimeUnit.MILLISECONDS);
            fail("Expected the pending load to block completion");
        } catch (TimeoutException expected) {
            // The server has not acknowledged the request yet.
        }
    }
}
