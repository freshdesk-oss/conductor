package com.netflix.conductor.model;

import java.util.Set;

public class WorkflowScanRequest {

    private final int segment;
    private final int segments;
    private final String cursor;
    private final int pageSize;
    private final Set<WorkflowModel.Status> statuses;
    private final Long updatedAfter;

    public WorkflowScanRequest(
            int segment,
            int segments,
            String cursor,
            int pageSize,
            Set<WorkflowModel.Status> statuses,
            Long updatedAfter) {
        this.segment = segment;
        this.segments = segments;
        this.cursor = cursor;
        this.pageSize = pageSize;
        this.statuses = statuses == null ? Set.of() : statuses;
        this.updatedAfter = updatedAfter;
    }

    public int getSegment() {
        return segment;
    }

    public int getSegments() {
        return segments;
    }

    /** Null to start the segment. */
    public String getCursor() {
        return cursor;
    }

    public int getPageSize() {
        return pageSize;
    }

    /** Empty means every status. */
    public Set<WorkflowModel.Status> getStatuses() {
        return statuses;
    }

    /** Epoch millis; null means no limit. */
    public Long getUpdatedAfter() {
        return updatedAfter;
    }
}
