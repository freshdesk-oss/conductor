package com.netflix.conductor.scylla.dao

import com.netflix.conductor.common.config.ObjectMapperProvider
import com.netflix.conductor.common.metadata.workflow.WorkflowDef
import com.netflix.conductor.core.exception.TransientException
import com.netflix.conductor.model.WorkflowModel
import com.netflix.conductor.model.WorkflowScanItem
import com.netflix.conductor.model.WorkflowScanRequest
import com.netflix.conductor.scylla.config.ScyllaProperties
import com.netflix.conductor.scylla.util.Statements
import com.netflix.conductor.scylla.util.TokenRange

import com.datastax.driver.core.BoundStatement
import com.datastax.driver.core.ConsistencyLevel
import com.datastax.driver.core.PreparedStatement
import com.datastax.driver.core.ResultSet
import com.datastax.driver.core.Row
import com.datastax.driver.core.Session
import com.datastax.driver.core.exceptions.DriverInternalError
import com.fasterxml.jackson.databind.ObjectMapper
import spock.lang.Specification

import static com.netflix.conductor.model.WorkflowModel.Status.PAUSED
import static com.netflix.conductor.model.WorkflowModel.Status.RUNNING

class ScyllaWorkflowScanDAOSpec extends Specification {

    ObjectMapper objectMapper = new ObjectMapperProvider().getObjectMapper()

    Session session = Mock()
    PreparedStatement prepared = Mock()
    BoundStatement bound = Mock()
    ScyllaWorkflowScanDAO dao = new ScyllaWorkflowScanDAO(session, objectMapper, new ScyllaProperties(), new Statements('conductor'))

    def "scan statement reads workflow rows of a token range"() {
        given:
        def statements = new Statements('conductor')

        expect:
        statements.getScanWorkflowsStatement(true) ==
                "SELECT token(workflow_id,shard_id),workflow_id,shard_id,payload FROM conductor.workflows" +
                " WHERE token(workflow_id,shard_id)>? AND token(workflow_id,shard_id)<=? AND entity='workflow'" +
                " LIMIT ? ALLOW FILTERING BYPASS CACHE;"
        !statements.getScanWorkflowsStatement(false).contains('BYPASS CACHE')
    }

    def "pages through a segment, resumes from the cursor and ends with a null cursor"() {
        given:
        def range = TokenRange.forSegment(0, 1)
        1 * session.prepare({ it.contains('BYPASS CACHE') }) >> prepared
        1 * prepared.setConsistencyLevel(ConsistencyLevel.LOCAL_ONE) >> prepared

        when: 'a full page'
        def first = dao.scan(new WorkflowScanRequest(0, 1, null, 2, EnumSet.of(RUNNING), null))

        then:
        1 * prepared.bind(range.start, range.end, 2) >> bound
        1 * session.execute(bound) >> rows(row(10L, 'RUNNING'), row(20L, 'COMPLETED'))
        first.items*.status == ['RUNNING']
        first.scannedCount == 2
        first.nextCursor == '20'

        when: 'the next page is short'
        def second = dao.scan(new WorkflowScanRequest(0, 1, first.nextCursor, 2, EnumSet.of(RUNNING), null))

        then:
        1 * prepared.bind(20L, range.end, 2) >> bound
        1 * session.execute(bound) >> rows(row(30L, 'RUNNING'))
        second.items*.status == ['RUNNING']
        second.nextCursor == null
    }

    def "a full page that reaches the segment's last token ends the segment"() {
        given:
        session.prepare(_ as String) >> prepared
        prepared.setConsistencyLevel(_) >> prepared
        prepared.bind(*_) >> bound
        session.execute(bound) >> rows(row(Long.MAX_VALUE - 1, 'RUNNING'), row(Long.MAX_VALUE, 'PAUSED'))

        when:
        def page = dao.scan(new WorkflowScanRequest(1, 2, null, 2, EnumSet.noneOf(WorkflowModel.Status), null))

        then:
        page.items*.status == ['RUNNING', 'PAUSED']
        page.nextCursor == null
    }

    def "an empty page can still have more rows behind it"() {
        given:
        session.prepare(_ as String) >> prepared
        prepared.setConsistencyLevel(_) >> prepared
        prepared.bind(*_) >> bound
        session.execute(bound) >> rows(row(10L, 'COMPLETED'), row(20L, 'TERMINATED'))

        when:
        def page = dao.scan(new WorkflowScanRequest(0, 1, null, 2, EnumSet.of(RUNNING, PAUSED), null))

        then:
        page.items.isEmpty()
        page.scannedCount == 2
        page.nextCursor == '20'
    }

    def "unparseable rows are reported, not returned"() {
        given:
        session.prepare(_ as String) >> prepared
        prepared.setConsistencyLevel(_) >> prepared
        prepared.bind(*_) >> bound
        def broken = Mock(Row) {
            getLong(0) >> 10L
            getUUID(1) >> UUID.fromString('00000000-0000-0000-0000-000000000001')
            getString(3) >> '{not json'
        }
        session.execute(bound) >> rows(broken, row(20L, 'RUNNING'))

        when:
        def page = dao.scan(new WorkflowScanRequest(0, 1, null, 10, EnumSet.noneOf(WorkflowModel.Status), null))

        then:
        page.unparseableWorkflowIds == ['00000000-0000-0000-0000-000000000001']
        page.items*.status == ['RUNNING']
    }

    def "driver failures become a transient error"() {
        given:
        session.prepare(_ as String) >> prepared
        prepared.setConsistencyLevel(_) >> prepared
        prepared.bind(*_) >> bound
        session.execute(bound) >> { throw new DriverInternalError('boom') }

        when:
        dao.scan(new WorkflowScanRequest(0, 4, null, 10, EnumSet.noneOf(WorkflowModel.Status), null))

        then:
        thrown(TransientException)
    }

    def "a cursor outside the segment is rejected"() {
        when:
        dao.scan(new WorkflowScanRequest(1, 4, String.valueOf(Long.MIN_VALUE + 5), 10, EnumSet.noneOf(WorkflowModel.Status), null))

        then:
        thrown(IllegalArgumentException)
        0 * session.execute(_)
    }

    def "reads metadata from a payload stored the way ScyllaExecutionDAO stores it"() {
        given:
        def workflow = new WorkflowModel()
        workflow.workflowId = 'wf-1'
        workflow.status = PAUSED
        workflow.correlationId = '467291'
        workflow.parentWorkflowId = 'parent-1'
        workflow.createTime = 1000L
        workflow.updatedTime = 2000L
        workflow.workflowDefinition = new WorkflowDef(name: 'journey_flow', version: 3)
        workflow.input = [accountId: 467291, entityId: 9]
        workflow.tasks = []

        when:
        def item = dao.toItem('wf-1', 467291, objectMapper.writeValueAsString(workflow))

        then:
        item.workflowId == 'wf-1'
        item.shardId == 467291
        item.status == 'PAUSED'
        item.workflowName == 'journey_flow'
        item.workflowVersion == 3
        item.correlationId == '467291'
        item.accountId == '467291'
        item.parentWorkflowId == 'parent-1'
        item.createTime == 1000L
        item.updatedTime == 2000L
        item.endTime == 0L
    }

    def "payloads that are not JSON objects can't be read"() {
        expect:
        dao.toItem('wf-1', 1, payload) == null

        where:
        payload << ['{not json', null, '"a string"']
    }

    def "status filter keeps only the requested statuses"() {
        given:
        def request = scanRequest(EnumSet.of(RUNNING, PAUSED), null)

        expect:
        ScyllaWorkflowScanDAO.matches(item('RUNNING', 1L, null), request)
        ScyllaWorkflowScanDAO.matches(item('PAUSED', 1L, null), request)
        !ScyllaWorkflowScanDAO.matches(item('COMPLETED', 1L, null), request)
        !ScyllaWorkflowScanDAO.matches(item(null, 1L, null), request)
        !ScyllaWorkflowScanDAO.matches(item('SOMETHING_ELSE', 1L, null), request)
        !ScyllaWorkflowScanDAO.matches(item(null, 1L, null), scanRequest(Set.of(RUNNING), null))
    }

    def "no filters match everything"() {
        expect:
        ScyllaWorkflowScanDAO.matches(item('COMPLETED', 1L, null), scanRequest(null, null))
        ScyllaWorkflowScanDAO.matches(item(null, null, null), scanRequest(null, null))
    }

    def "updatedAfter compares the latest of update, end and create time"() {
        given:
        def request = scanRequest(null, 5000L)

        expect:
        ScyllaWorkflowScanDAO.matches(item('COMPLETED', 6000L, null), request)
        ScyllaWorkflowScanDAO.matches(item('COMPLETED', 1000L, 7000L), request)
        !ScyllaWorkflowScanDAO.matches(item('COMPLETED', 5000L, 4000L), request)
        !ScyllaWorkflowScanDAO.matches(item('RUNNING', null, null), request)
    }

    private ResultSet rows(Row... rows) {
        Mock(ResultSet) {
            iterator() >> Arrays.asList(rows).iterator()
        }
    }

    private Row row(long token, String status) {
        def payload = objectMapper.writeValueAsString([status: status, workflowDefinition: [name: 'wf', version: 1]])
        Mock(Row) {
            getLong(0) >> token
            getUUID(1) >> UUID.randomUUID()
            getString(3) >> payload
        }
    }

    private static WorkflowScanRequest scanRequest(Set<WorkflowModel.Status> statuses, Long updatedAfter) {
        new WorkflowScanRequest(0, 1, null, 100, statuses, updatedAfter)
    }

    private static WorkflowScanItem item(String status, Long updatedTime, Long endTime) {
        def item = new WorkflowScanItem()
        item.status = status
        item.updatedTime = updatedTime
        item.endTime = endTime
        item.createTime = 100L
        item
    }
}
