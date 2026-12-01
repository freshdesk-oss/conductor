package com.netflix.conductor.model;

import java.util.ArrayList;
import java.util.List;

/**
 * One page of a workflow scan. Filters run after rows are read, so a page can be empty while more
 * rows remain: keep paging until {@code nextCursor} is null.
 */
public class WorkflowScanPage {

    private List<WorkflowScanItem> items = new ArrayList<>();
    private String nextCursor;
    private int scannedCount;
    private List<String> unparseableWorkflowIds = new ArrayList<>();

    public List<WorkflowScanItem> getItems() {
        return items;
    }

    public void setItems(List<WorkflowScanItem> items) {
        this.items = items;
    }

    /** Null when the segment is finished. */
    public String getNextCursor() {
        return nextCursor;
    }

    public void setNextCursor(String nextCursor) {
        this.nextCursor = nextCursor;
    }

    /** Workflow rows read for this page, before filtering. */
    public int getScannedCount() {
        return scannedCount;
    }

    public void setScannedCount(int scannedCount) {
        this.scannedCount = scannedCount;
    }

    /** Workflows whose stored JSON could not be parsed; they are not in {@code items}. */
    public List<String> getUnparseableWorkflowIds() {
        return unparseableWorkflowIds;
    }

    public void setUnparseableWorkflowIds(List<String> unparseableWorkflowIds) {
        this.unparseableWorkflowIds = unparseableWorkflowIds;
    }
}
