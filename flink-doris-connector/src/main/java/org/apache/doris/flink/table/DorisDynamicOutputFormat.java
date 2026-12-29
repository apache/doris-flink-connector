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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.cfg.DorisReadOptions;
import org.apache.doris.flink.exception.DorisException;
import org.apache.doris.flink.exception.StreamLoadException;
import org.apache.doris.flink.rest.RestService;
import org.apache.doris.flink.rest.models.BackendV2;
import org.apache.doris.flink.rest.models.Schema;
import org.apache.doris.flink.table.DorisStreamLoad.FlushReason;
import org.apache.flink.api.common.io.RichOutputFormat;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.util.ExecutorThreadFactory;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.CollectionUtil;
import org.apache.http.HttpEntity;
import org.apache.http.entity.ContentProducer;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.EntityTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.StringJoiner;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.flink.table.data.RowData.createFieldGetter;


/**
 * DorisDynamicOutputFormat
 **/
public class DorisDynamicOutputFormat<T> extends RichOutputFormat<T> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DorisDynamicOutputFormat.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String COLUMNS_KEY = "columns";
    private static final String FIELD_DELIMITER_KEY = "column_separator";
    private static final String FIELD_DELIMITER_DEFAULT = "\t";
    private static final String LINE_DELIMITER_KEY = "line_delimiter";
    private static final String LINE_DELIMITER_DEFAULT = "\n";
    private static final String FORMAT_KEY = "format";
    private static final String FORMAT_JSON_VALUE = "json";
    private static final String NULL_VALUE = "\\N";
    private static final String ESCAPE_DELIMITERS_KEY = "escape_delimiters";
    private static final String ESCAPE_DELIMITERS_DEFAULT = "false";
    private static final String DORIS_DELETE_SIGN = "__DORIS_DELETE_SIGN__";
    private static final String UNIQUE_KEYS_TYPE = "UNIQUE_KEYS";
    private final String[] fieldNames;
    private final boolean jsonFormat;
    private final RowData.FieldGetter[] fieldGetters;
    private final LogicalType[] logicalTypes;
    private List<byte[]> batch = new ArrayList<>();
    private long batchBytes = 0L;
    private String fieldDelimiter;
    private String lineDelimiter;
    private DorisOptions options;
    private DorisReadOptions readOptions;
    private DorisExecutionOptions executionOptions;
    private DorisStreamLoad dorisStreamLoad;
    private String keysType;
    private List<BackendV2.BackendRowV2> backends;
    private long pos = 0L;
    private int subtaskId = 0;
    private transient volatile boolean closed = false;
    private transient ScheduledExecutorService scheduler;
    private transient ScheduledFuture<?> scheduledFuture;
    private transient ExecutorService loadExecutor;
    private transient Future<?> pendingLoad;
    private transient volatile Exception flushException;

    public DorisDynamicOutputFormat(DorisOptions option,
                                    DorisReadOptions readOptions,
                                    DorisExecutionOptions executionOptions,
                                    LogicalType[] logicalTypes,
                                    String[] fieldNames) {
        this.options = option;
        this.readOptions = readOptions;
        this.executionOptions = executionOptions;
        this.fieldNames = fieldNames;
        this.jsonFormat = FORMAT_JSON_VALUE.equalsIgnoreCase(executionOptions.getStreamLoadProp().getProperty(FORMAT_KEY));
        this.keysType = parseKeysType();


        handleStreamloadProp();
        this.logicalTypes = logicalTypes;
        this.fieldGetters = new RowData.FieldGetter[logicalTypes.length];
        for (int i = 0; i < logicalTypes.length; i++) {
            fieldGetters[i] = createFieldGetter(logicalTypes[i], i);
        }

    }

    /**
     * parse table keysType
     *
     * @return keysType
     */
    private String parseKeysType() {
        try {
            Schema schema = RestService.getSchema(options, readOptions, LOG);
            return schema.getKeysType();
        } catch (DorisException e) {
            throw new RuntimeException("Failed fetch doris table schema: " + options.getTableIdentifier());
        }
    }

    /**
     * A builder used to set parameters to the output format's configuration in a fluent way.
     *
     * @return builder
     */
    public static Builder builder() {
        return new Builder();
    }

    private void handleStreamloadProp() {
        Properties streamLoadProp = executionOptions.getStreamLoadProp();
        if (jsonFormat) {
            Object stripOuterArray = streamLoadProp.remove("strip_outer_array");
            Object readByLine = streamLoadProp.setProperty("read_json_by_line", "true");
            if ("true".equalsIgnoreCase(String.valueOf(stripOuterArray))) {
                LOG.warn("Ignoring strip_outer_array=true because JSON records are sent one per line.");
            }
            if (readByLine != null && !Boolean.parseBoolean(readByLine.toString())) {
                LOG.warn("Overriding read_json_by_line={} with true for JSON records.", readByLine);
            }
        }
        boolean ifEscape = Boolean.parseBoolean(streamLoadProp.getProperty(ESCAPE_DELIMITERS_KEY, ESCAPE_DELIMITERS_DEFAULT));
        if (ifEscape) {
            this.fieldDelimiter = escapeString(streamLoadProp.getProperty(FIELD_DELIMITER_KEY,
                    FIELD_DELIMITER_DEFAULT));
            this.lineDelimiter = escapeString(streamLoadProp.getProperty(LINE_DELIMITER_KEY,
                    LINE_DELIMITER_DEFAULT));

            if (streamLoadProp.contains(ESCAPE_DELIMITERS_KEY)) {
                streamLoadProp.remove(ESCAPE_DELIMITERS_KEY);
            }
        } else {
            this.fieldDelimiter = streamLoadProp.getProperty(FIELD_DELIMITER_KEY,
                    FIELD_DELIMITER_DEFAULT);
            this.lineDelimiter = streamLoadProp.getProperty(LINE_DELIMITER_KEY,
                    LINE_DELIMITER_DEFAULT);
        }

        //add column key when fieldNames is not empty
        if (!streamLoadProp.containsKey(COLUMNS_KEY) && fieldNames != null && fieldNames.length > 0) {
            String columns = String.join(",", Arrays.stream(fieldNames).map(item -> String.format("`%s`", item.trim().replace("`", ""))).collect(Collectors.toList()));
            if (enableBatchDelete()) {
                columns = String.format("%s,%s", columns, DORIS_DELETE_SIGN);
            }
            streamLoadProp.put(COLUMNS_KEY, columns);
        }
    }

    private String escapeString(String s) {
        Pattern p = Pattern.compile("\\\\x(\\d{2})");
        Matcher m = p.matcher(s);

        StringBuffer buf = new StringBuffer();
        while (m.find()) {
            m.appendReplacement(buf, String.format("%s", (char) Integer.parseInt(m.group(1))));
        }
        m.appendTail(buf);
        return buf.toString();
    }

    private boolean enableBatchDelete() {
        return executionOptions.getEnableDelete() && UNIQUE_KEYS_TYPE.equals(keysType);
    }

    @Override
    public void configure(Configuration configuration) {
    }

    @Override
    public void open(int taskNumber, int numTasks) throws IOException {
        this.subtaskId = taskNumber;
        this.backends = settingBackends();
        String backend = getAvailableBackend();
        dorisStreamLoad = new DorisStreamLoad(
                backend,
                options.getTableIdentifier().split("\\.")[0],
                options.getTableIdentifier().split("\\.")[1],
                options.getUsername(),
                options.getPassword(),
                executionOptions.getStreamLoadProp(),
                readOptions,
                executionOptions.getLabelPrefix());

        loadExecutor = Executors.newSingleThreadExecutor(new ExecutorThreadFactory("doris-async-streamload-" + subtaskId));
        if (executionOptions.getBatchIntervalMs() != 0 && executionOptions.getBatchSize() != 1) {
            this.scheduler = Executors.newScheduledThreadPool(1, new ExecutorThreadFactory("doris-streamload-output" +
                    "-format"));
            long interval = executionOptions.getBatchIntervalMs();
            this.scheduledFuture = this.scheduler.scheduleWithFixedDelay(
                    this::flushOnInterval, interval, interval, TimeUnit.MILLISECONDS);
        }
    }

    synchronized void flushOnInterval() {
        if (closed || flushException != null) {
            return;
        }
        // Skip this tick and keep buffering while the previous load is in flight.
        if (pendingLoad != null && !pendingLoad.isDone()) {
            return;
        }
        try {
            flushAsync(FlushReason.INTERVAL);
        } catch (Exception e) {
            if (flushException == null) {
                flushException = e;
            }
        }
    }

    private void checkFlushException() throws IOException {
        if (flushException != null) {
            throw new IOException("Writing records to streamload failed.", flushException);
        }
    }

    @Override
    public synchronized void writeRecord(T row) throws IOException {
        checkFlushException();
        addBatch(row);
        if (executionOptions.getBatchSize() > 0 && batch.size() >= executionOptions.getBatchSize()) {
            flushAsync(FlushReason.BATCH_SIZE);
        } else if (batchBytes >= executionOptions.getMaxBatchBytes()) {
            flushAsync(FlushReason.BATCH_BYTES);
        }
    }

    private void addBatch(T row) throws IOException {
        String record;
        if (row instanceof RowData) {
            RowData rowData = (RowData) row;
            Map<String, String> valueMap = new HashMap<>();
            StringJoiner value = new StringJoiner(this.fieldDelimiter);
            for (int i = 0; i < rowData.getArity() && i < fieldGetters.length; ++i) {
                Object field = fieldGetters[i].getFieldOrNull(rowData);
                // Compatible date types
                if(field != null && LogicalTypeRoot.DATE.equals(logicalTypes[i].getTypeRoot())) {
                    field = Date.valueOf(LocalDate.ofEpochDay((int) field));
                }
                if (jsonFormat) {
                    valueMap.put(this.fieldNames[i], field != null ? field.toString() : null);
                } else {
                    value.add(field != null ? field.toString() : NULL_VALUE);
                }
            }
            // add doris delete sign
            if (enableBatchDelete()) {
                if (jsonFormat) {
                    valueMap.put(DORIS_DELETE_SIGN, parseDeleteSign(rowData.getRowKind()));
                } else {
                    value.add(parseDeleteSign(rowData.getRowKind()));
                }
            }
            record = jsonFormat ? OBJECT_MAPPER.writeValueAsString(valueMap) : value.toString();
        } else if (row instanceof String) {
            record = (String) row;
        } else {
            throw new RuntimeException("The type of element should be 'RowData' or 'String' only.");
        }
        byte[] bytes = record.getBytes(StandardCharsets.UTF_8);
        batchBytes += bytes.length;
        batch.add(bytes);
    }

    private String parseDeleteSign(RowKind rowKind) {
        if (RowKind.INSERT.equals(rowKind) || RowKind.UPDATE_AFTER.equals(rowKind)) {
            return "0";
        } else if (RowKind.DELETE.equals(rowKind) || RowKind.UPDATE_BEFORE.equals(rowKind)) {
            return "1";
        } else {
            throw new RuntimeException("Unrecognized row kind:" + rowKind.toString());
        }
    }


    @Override
    public synchronized void close() throws IOException {
        if (!closed) {
            closed = true;

            if (this.scheduledFuture != null) {
                scheduledFuture.cancel(false);
                this.scheduler.shutdown();
            }

            try {
                flush(FlushReason.CLOSE);
            } catch (Exception e) {
                LOG.warn("Writing records to doris failed.", e);
                throw new RuntimeException("Writing records to doris failed.", e);
            } finally {
                loadExecutor.shutdownNow();
                this.dorisStreamLoad.close();
            }
        }
        checkFlushException();
    }

    public synchronized void flush() throws IOException {
        flush(FlushReason.CHECKPOINT);
    }

    private void flush(FlushReason reason) throws IOException {
        checkFlushException();
        flushAsync(reason);
        // Checkpoint and close must wait for the last submitted batch even if the buffer is empty.
        waitForStreamLoadFinish();
    }

    private void flushAsync(FlushReason reason) throws IOException {
        if (batch.isEmpty()) {
            return;
        }
        // Wait for the previous batch to finish before submitting the current one.
        waitForStreamLoadFinish();
        // Keep the submitted rows intact until the last retry finishes.
        List<byte[]> rows = batch;
        pendingLoad = loadExecutor.submit(() -> {
            try {
                loadWithRetries(createBatchEntity(rows, lineDelimiter), reason);
                return null;
            } catch (Exception e) {
                flushException = e;
                throw e;
            }
        });
        batch = new ArrayList<>();
        batchBytes = 0;
    }

    static HttpEntity createBatchEntity(List<byte[]> rows, String lineDelimiter) {
        byte[] delimiter = lineDelimiter.getBytes(StandardCharsets.UTF_8);
        long contentLength = rows.stream().mapToLong(row -> row.length).sum()
                + (long) Math.max(0, rows.size() - 1) * delimiter.length;
        ContentProducer producer = out -> {
            for (int i = 0; i < rows.size(); i++) {
                if (i > 0) {
                    out.write(delimiter);
                }
                out.write(rows.get(i));
            }
            out.flush();
        };
        EntityTemplate entity = new EntityTemplate(producer) {
            @Override
            public long getContentLength() {
                return contentLength;
            }
        };
        entity.setContentType(ContentType.TEXT_PLAIN.withCharset(StandardCharsets.UTF_8).toString());
        return entity;
    }

    private void waitForStreamLoadFinish() throws IOException {
        if (pendingLoad == null) {
            return;
        }
        try {
            pendingLoad.get();
            pendingLoad = null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for Stream Load", e);
        } catch (ExecutionException e) {
            throw new IOException(e.getCause());
        }
    }

    private void loadWithRetries(HttpEntity entity, FlushReason reason) throws IOException {
        // refresh backend
        dorisStreamLoad.setHostPort(getAvailableBackend());

        for (int i = 0; i <= executionOptions.getMaxRetries(); i++) {
            try {
                dorisStreamLoad.load(entity, reason);
                break;
            } catch (StreamLoadException e) {
                LOG.error("doris sink error, retry times = {}", i, e);
                if (i >= executionOptions.getMaxRetries()) {
                    throw new IOException(e);
                }
                try {
                    dorisStreamLoad.setHostPort(getAvailableBackend());
                    LOG.warn("stream load error,switch be: {}", dorisStreamLoad.getLoadUrlStr(), e);
                    Thread.sleep(1000L * ( i + 1 ));
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new IOException("unable to flush; interrupted while doing another attempt", e);
                }
            }
        }

    }

    @Deprecated
    private String getBackend() throws IOException {
        try {
            //get be url from fe
            return RestService.randomBackend(options, readOptions, LOG);
        } catch (IOException | DorisException e) {
            LOG.error("get backends info fail", e);
            throw new IOException(e);
        }
    }

    private List<BackendV2.BackendRowV2> settingBackends(){
        try {
            List<BackendV2.BackendRowV2> backendsV2 = RestService.getBackendsV2(options, readOptions, LOG);
            if(CollectionUtil.isNullOrEmpty(backendsV2)){
                throw new RuntimeException("get no available backend.");
            }
            return backendsV2;
        } catch (Exception e) {
            LOG.error("get backends lists fail", e);
            throw new RuntimeException(e);
        }
    }

    public String getAvailableBackend() {
        long tmp = pos + backends.size();
        while (pos < tmp) {
            BackendV2.BackendRowV2 backend =
                    backends.get((int) ((pos + subtaskId) % backends.size()));
            pos++;
            return backend.toBackendString();
        }
        throw new RuntimeException("error cause no available backend.");
    }

    /**
     * Builder for {@link DorisDynamicOutputFormat}.
     */
    public static class Builder {
        private DorisOptions.Builder optionsBuilder;
        private DorisReadOptions readOptions;
        private DorisExecutionOptions executionOptions;
        private DataType[] fieldDataTypes;
        private String[] fieldNames;

        public Builder() {
            this.optionsBuilder = DorisOptions.builder();
        }

        public Builder setFenodes(String fenodes) {
            this.optionsBuilder.setFenodes(fenodes);
            return this;
        }

        public Builder setUsername(String username) {
            this.optionsBuilder.setUsername(username);
            return this;
        }

        public Builder setPassword(String password) {
            this.optionsBuilder.setPassword(password);
            return this;
        }

        public Builder setTableIdentifier(String tableIdentifier) {
            this.optionsBuilder.setTableIdentifier(tableIdentifier);
            return this;
        }

        public Builder setReadOptions(DorisReadOptions readOptions) {
            this.readOptions = readOptions;
            return this;
        }

        public Builder setExecutionOptions(DorisExecutionOptions executionOptions) {
            this.executionOptions = executionOptions;
            return this;
        }

        public Builder setFieldNames(String[] fieldNames) {
            this.fieldNames = fieldNames;
            return this;
        }

        public Builder setFieldDataTypes(DataType[] fieldDataTypes) {
            this.fieldDataTypes = fieldDataTypes;
            return this;
        }

        public DorisDynamicOutputFormat build() {
            final LogicalType[] logicalTypes =
                    Arrays.stream(fieldDataTypes)
                            .map(DataType::getLogicalType)
                            .toArray(LogicalType[]::new);
            return new DorisDynamicOutputFormat(
                    optionsBuilder.build(), readOptions, executionOptions, logicalTypes, fieldNames
            );
        }


    }
}