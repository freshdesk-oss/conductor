package com.netflix.conductor.service;

import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import com.netflix.conductor.dao.WorkflowScanDAO;
import com.netflix.conductor.model.WorkflowModel;
import com.netflix.conductor.model.WorkflowScanPage;
import com.netflix.conductor.model.WorkflowScanRequest;

@Service
@ConditionalOnProperty(name = WorkflowScanService.ENABLED_PROPERTY, havingValue = "true")
public class WorkflowScanService {

    public static final String ENABLED_PROPERTY = "conductor.migration.workflow-scan.enabled";

    static final int MAX_SEGMENTS = 4096;
    static final int MAX_PAGE_SIZE = 5000;

    private final ObjectProvider<WorkflowScanDAO> workflowScanDAOProvider;

    public WorkflowScanService(ObjectProvider<WorkflowScanDAO> workflowScanDAOProvider) {
        this.workflowScanDAOProvider = workflowScanDAOProvider;
    }

    public WorkflowScanPage scan(
            int segment,
            int segments,
            String cursor,
            int pageSize,
            List<String> statuses,
            Long updatedAfter) {
        if (segments < 1 || segments > MAX_SEGMENTS) {
            throw new IllegalArgumentException(
                    "segments must be between 1 and " + MAX_SEGMENTS + ", got " + segments);
        }
        if (segment < 0 || segment >= segments) {
            throw new IllegalArgumentException(
                    "segment must be between 0 and " + (segments - 1) + ", got " + segment);
        }
        if (pageSize < 1 || pageSize > MAX_PAGE_SIZE) {
            throw new IllegalArgumentException(
                    "pageSize must be between 1 and " + MAX_PAGE_SIZE + ", got " + pageSize);
        }
        if (updatedAfter != null && updatedAfter < 0) {
            throw new IllegalArgumentException("updatedAfter must not be negative");
        }

        WorkflowScanDAO workflowScanDAO = workflowScanDAOProvider.getIfAvailable();
        if (workflowScanDAO == null) {
            throw new UnsupportedOperationException(
                    "Workflow scan is not available for the configured conductor.db.type");
        }
        return workflowScanDAO.scan(
                new WorkflowScanRequest(
                        segment,
                        segments,
                        cursor == null || cursor.isBlank() ? null : cursor.trim(),
                        pageSize,
                        parseStatuses(statuses),
                        updatedAfter));
    }

    static Set<WorkflowModel.Status> parseStatuses(List<String> statuses) {
        Set<WorkflowModel.Status> parsed = EnumSet.noneOf(WorkflowModel.Status.class);
        if (statuses == null) {
            return parsed;
        }
        for (String status : statuses) {
            if (status == null || status.isBlank()) {
                continue;
            }
            try {
                parsed.add(WorkflowModel.Status.valueOf(status.trim().toUpperCase(Locale.ROOT)));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                        String.format(
                                "Unknown workflow status '%s'. Expected one of %s",
                                status, EnumSet.allOf(WorkflowModel.Status.class)));
            }
        }
        return parsed;
    }
}
