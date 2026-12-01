package com.netflix.conductor.rest.controllers;

import java.util.List;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.netflix.conductor.model.WorkflowScanPage;
import com.netflix.conductor.service.WorkflowScanService;

import io.swagger.v3.oas.annotations.Operation;

import static com.netflix.conductor.rest.config.RequestMappingConstants.ADMIN;

@RestController
@RequestMapping(ADMIN + "/migration")
@ConditionalOnProperty(name = WorkflowScanService.ENABLED_PROPERTY, havingValue = "true")
public class WorkflowScanResource {

    private final WorkflowScanService workflowScanService;

    public WorkflowScanResource(WorkflowScanService workflowScanService) {
        this.workflowScanService = workflowScanService;
    }

    @GetMapping("/workflows")
    @Operation(
            summary =
                    "List workflows from the execution store, one segment page at a time. Pages can"
                            + " be empty; stop when nextCursor is null.")
    public WorkflowScanPage listWorkflows(
            @RequestParam(value = "segment", defaultValue = "0", required = false) int segment,
            @RequestParam(value = "segments", defaultValue = "1", required = false) int segments,
            @RequestParam(value = "cursor", required = false) String cursor,
            @RequestParam(value = "pageSize", defaultValue = "500", required = false)
                    int pageSize,
            @RequestParam(value = "status", required = false) List<String> status,
            @RequestParam(value = "updatedAfter", required = false) Long updatedAfter) {
        return workflowScanService.scan(segment, segments, cursor, pageSize, status, updatedAfter);
    }
}
