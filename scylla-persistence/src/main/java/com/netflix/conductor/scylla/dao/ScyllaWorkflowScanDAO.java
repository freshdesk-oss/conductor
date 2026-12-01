package com.netflix.conductor.scylla.dao;

import java.util.Objects;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.netflix.conductor.core.exception.TransientException;
import com.netflix.conductor.dao.WorkflowScanDAO;
import com.netflix.conductor.metrics.Monitors;
import com.netflix.conductor.model.WorkflowModel;
import com.netflix.conductor.model.WorkflowScanItem;
import com.netflix.conductor.model.WorkflowScanPage;
import com.netflix.conductor.model.WorkflowScanRequest;
import com.netflix.conductor.scylla.config.ScyllaProperties;
import com.netflix.conductor.scylla.util.Statements;
import com.netflix.conductor.scylla.util.TokenRange;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.exceptions.DriverException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Pages through the workflow rows ({@code entity = 'workflow'}, one per workflow) of the
 * "workflows" table in token order. Status and timestamps are inside the row's JSON, so filters run
 * after the rows are read. The cursor is the token of the last row read. If two partitions share a
 * token at a page boundary, the second is skipped; with Murmur3 that is very unlikely.
 */
public class ScyllaWorkflowScanDAO implements WorkflowScanDAO {

    private static final Logger LOGGER = LoggerFactory.getLogger(ScyllaWorkflowScanDAO.class);
    private static final String CLASS_NAME = ScyllaWorkflowScanDAO.class.getSimpleName();

    private final Session session;
    private final ObjectMapper objectMapper;
    private final ScyllaProperties properties;
    private final Statements statements;

    // Prepared on first use, so a cluster that rejects BYPASS CACHE fails the scan, not startup.
    private volatile PreparedStatement scanStatement;

    public ScyllaWorkflowScanDAO(
            Session session,
            ObjectMapper objectMapper,
            ScyllaProperties properties,
            Statements statements) {
        this.session = session;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.statements = statements;
    }

    @Override
    public WorkflowScanPage scan(WorkflowScanRequest request) {
        TokenRange range = TokenRange.forSegment(request.getSegment(), request.getSegments());
        long from = range.resumeAfter(request.getCursor());
        BoundStatement statement =
                scanStatement().bind(from, range.getEnd(), request.getPageSize());
        statement.setFetchSize(request.getPageSize());

        WorkflowScanPage page = new WorkflowScanPage();
        long lastToken = from;
        int scanned = 0;
        try {
            for (Row row : session.execute(statement)) {
                scanned++;
                lastToken = row.getLong(0);
                String workflowId = String.valueOf(row.getUUID(1));
                WorkflowScanItem item = toItem(workflowId, row.getInt(2), row.getString(3));
                if (item == null) {
                    LOGGER.warn("Workflow scan could not parse workflow {}", workflowId);
                    page.getUnparseableWorkflowIds().add(workflowId);
                } else if (matches(item, request)) {
                    page.getItems().add(item);
                }
            }
        } catch (DriverException e) {
            Monitors.error(CLASS_NAME, "scan");
            String message =
                    String.format(
                            "Workflow scan failed for segment %d of %d",
                            request.getSegment(), request.getSegments());
            LOGGER.error(message, e);
            throw new TransientException(message, e);
        }

        page.setScannedCount(scanned);
        boolean segmentFinished = scanned < request.getPageSize() || lastToken == range.getEnd();
        page.setNextCursor(segmentFinished ? null : String.valueOf(lastToken));
        return page;
    }

    private PreparedStatement scanStatement() {
        if (scanStatement == null) {
            synchronized (this) {
                if (scanStatement == null) {
                    scanStatement =
                            session.prepare(
                                            statements.getScanWorkflowsStatement(
                                                    properties.isScanBypassCache()))
                                    .setConsistencyLevel(properties.getScanConsistencyLevel());
                }
            }
        }
        return scanStatement;
    }

    /** @return null if the payload is not a JSON object */
    WorkflowScanItem toItem(String workflowId, int shardId, String payload) {
        JsonNode node;
        try {
            node = payload == null ? null : objectMapper.readTree(payload);
        } catch (JsonProcessingException e) {
            return null;
        }
        if (node == null || !node.isObject()) {
            return null;
        }

        WorkflowScanItem item = new WorkflowScanItem();
        item.setWorkflowId(workflowId);
        item.setShardId(shardId);
        item.setStatus(text(node.path("status")));
        item.setCorrelationId(text(node.path("correlationId")));
        item.setParentWorkflowId(text(node.path("parentWorkflowId")));
        item.setCreateTime(number(node.path("createTime")));
        item.setUpdatedTime(number(node.path("updatedTime")));
        item.setEndTime(number(node.path("endTime")));
        item.setWorkflowName(text(node.path("workflowDefinition").path("name")));
        Long version = number(node.path("workflowDefinition").path("version"));
        item.setWorkflowVersion(version == null ? null : version.intValue());
        item.setAccountId(text(node.path("input").path("accountId")));
        return item;
    }

    static boolean matches(WorkflowScanItem item, WorkflowScanRequest request) {
        if (!request.getStatuses().isEmpty()) {
            WorkflowModel.Status status = parseStatus(item.getStatus());
            if (status == null || !request.getStatuses().contains(status)) {
                return false;
            }
        }
        return request.getUpdatedAfter() == null || lastModified(item) > request.getUpdatedAfter();
    }

    /** Latest of the update, end and create times; terminal transitions always set updatedTime. */
    static long lastModified(WorkflowScanItem item) {
        return Stream.of(item.getUpdatedTime(), item.getEndTime(), item.getCreateTime())
                .filter(Objects::nonNull)
                .mapToLong(Long::longValue)
                .max()
                .orElse(0);
    }

    private static WorkflowModel.Status parseStatus(String status) {
        try {
            return status == null ? null : WorkflowModel.Status.valueOf(status);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static String text(JsonNode node) {
        return node.isMissingNode() || node.isNull() ? null : node.asText();
    }

    private static Long number(JsonNode node) {
        return node.isNumber() ? node.asLong() : null;
    }
}
