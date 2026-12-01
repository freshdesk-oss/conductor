package com.netflix.conductor.service;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.ObjectProvider;

import com.netflix.conductor.dao.WorkflowScanDAO;
import com.netflix.conductor.model.WorkflowModel;
import com.netflix.conductor.model.WorkflowScanPage;
import com.netflix.conductor.model.WorkflowScanRequest;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class WorkflowScanServiceTest {

    private WorkflowScanDAO workflowScanDAO;
    private ObjectProvider<WorkflowScanDAO> provider;
    private WorkflowScanService service;

    @Before
    @SuppressWarnings("unchecked")
    public void setUp() {
        workflowScanDAO = mock(WorkflowScanDAO.class);
        provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(workflowScanDAO);
        service = new WorkflowScanService(provider);
    }

    @Test
    public void passesParsedRequestToTheDao() {
        WorkflowScanPage page = new WorkflowScanPage();
        when(workflowScanDAO.scan(any())).thenReturn(page);

        WorkflowScanPage result =
                service.scan(2, 8, " 12345 ", 250, Arrays.asList("running", " PAUSED "), 99L);

        assertSame(page, result);
        ArgumentCaptor<WorkflowScanRequest> captor =
                ArgumentCaptor.forClass(WorkflowScanRequest.class);
        verify(workflowScanDAO).scan(captor.capture());
        WorkflowScanRequest request = captor.getValue();
        assertEquals(2, request.getSegment());
        assertEquals(8, request.getSegments());
        assertEquals("12345", request.getCursor());
        assertEquals(250, request.getPageSize());
        assertEquals(
                EnumSet.of(WorkflowModel.Status.RUNNING, WorkflowModel.Status.PAUSED),
                request.getStatuses());
        assertEquals(Long.valueOf(99L), request.getUpdatedAfter());
    }

    @Test
    public void blankCursorAndNoStatusesMeanStartAndEverything() {
        when(workflowScanDAO.scan(any())).thenReturn(new WorkflowScanPage());

        service.scan(0, 1, "  ", 10, null, null);

        ArgumentCaptor<WorkflowScanRequest> captor =
                ArgumentCaptor.forClass(WorkflowScanRequest.class);
        verify(workflowScanDAO).scan(captor.capture());
        assertNull(captor.getValue().getCursor());
        assertTrue(captor.getValue().getStatuses().isEmpty());
        assertNull(captor.getValue().getUpdatedAfter());
    }

    @Test
    public void rejectsInvalidArguments() {
        assertRejected(0, 0, 10, null, null);
        assertRejected(0, WorkflowScanService.MAX_SEGMENTS + 1, 10, null, null);
        assertRejected(-1, 4, 10, null, null);
        assertRejected(4, 4, 10, null, null);
        assertRejected(0, 1, 0, null, null);
        assertRejected(0, 1, WorkflowScanService.MAX_PAGE_SIZE + 1, null, null);
        assertRejected(0, 1, 10, List.of("NOT_A_STATUS"), null);
        assertRejected(0, 1, 10, null, -1L);
        verify(workflowScanDAO, never()).scan(any());
    }

    @Test(expected = UnsupportedOperationException.class)
    public void failsClearlyWhenTheStoreHasNoScanSupport() {
        when(provider.getIfAvailable()).thenReturn(null);
        service.scan(0, 1, null, 10, null, null);
    }

    private void assertRejected(
            int segment, int segments, int pageSize, List<String> statuses, Long updatedAfter) {
        try {
            service.scan(segment, segments, null, pageSize, statuses, updatedAfter);
        } catch (IllegalArgumentException expected) {
            return;
        }
        throw new AssertionError(
                "Expected IllegalArgumentException for segment="
                        + segment
                        + " segments="
                        + segments
                        + " pageSize="
                        + pageSize
                        + " statuses="
                        + statuses
                        + " updatedAfter="
                        + updatedAfter);
    }
}
