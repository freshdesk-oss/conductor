package com.netflix.conductor.dao;

import com.netflix.conductor.model.WorkflowScanPage;
import com.netflix.conductor.model.WorkflowScanRequest;

/**
 * Lists workflows by reading the execution store directly, for stores with no index to search.
 * Used to migrate workflows to another Conductor.
 */
public interface WorkflowScanDAO {

    /** @throws IllegalArgumentException if the cursor is malformed or outside the segment */
    WorkflowScanPage scan(WorkflowScanRequest request);
}
