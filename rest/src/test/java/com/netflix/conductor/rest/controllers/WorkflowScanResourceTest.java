package com.netflix.conductor.rest.controllers;

import java.util.List;

import org.junit.Test;

import com.netflix.conductor.model.WorkflowScanPage;
import com.netflix.conductor.service.WorkflowScanService;

import static org.junit.Assert.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class WorkflowScanResourceTest {

    @Test
    public void delegatesToTheService() {
        WorkflowScanService service = mock(WorkflowScanService.class);
        WorkflowScanPage page = new WorkflowScanPage();
        List<String> statuses = List.of("RUNNING");
        when(service.scan(1, 4, "77", 100, statuses, 5L)).thenReturn(page);

        WorkflowScanResource resource = new WorkflowScanResource(service);

        assertSame(page, resource.listWorkflows(1, 4, "77", 100, statuses, 5L));
    }
}
