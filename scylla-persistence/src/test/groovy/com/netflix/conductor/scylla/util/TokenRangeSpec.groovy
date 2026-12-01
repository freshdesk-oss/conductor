package com.netflix.conductor.scylla.util

import spock.lang.Specification
import spock.lang.Unroll

class TokenRangeSpec extends Specification {

    def "a single segment covers the whole ring"() {
        when:
        def range = TokenRange.forSegment(0, 1)

        then:
        range.start == Long.MIN_VALUE
        range.end == Long.MAX_VALUE
    }

    @Unroll
    def "#segments segments are contiguous and cover the whole ring"() {
        when:
        def ranges = (0..<segments).collect { TokenRange.forSegment(it, segments) }

        then:
        ranges.first().start == Long.MIN_VALUE
        ranges.last().end == Long.MAX_VALUE
        (1..<segments).every { ranges[it].start == ranges[it - 1].end }
        ranges.every { it.start < it.end }

        where:
        segments << [2, 3, 7, 8, 1000, 4096]
    }

    def "segments are close to equal in size"() {
        when:
        def ranges = (0..<4).collect { TokenRange.forSegment(it, 4) }
        def sizes = ranges.collect { BigInteger.valueOf(it.end) - BigInteger.valueOf(it.start) }

        then:
        sizes.every { it == BigInteger.ONE.shiftLeft(62) || it == BigInteger.ONE.shiftLeft(62) - 1 }
    }

    @Unroll
    def "rejects segment #segment of #segments"() {
        when:
        TokenRange.forSegment(segment, segments)

        then:
        thrown(IllegalArgumentException)

        where:
        segment | segments
        -1      | 4
        4       | 4
        0       | 0
    }

    def "resumes from the start of the segment when there is no cursor"() {
        expect:
        TokenRange.forSegment(1, 4).resumeAfter(null) == TokenRange.forSegment(1, 4).start
    }

    def "resumes after a cursor inside the segment"() {
        given:
        def range = TokenRange.forSegment(1, 4)
        def token = range.start + 42

        expect:
        range.resumeAfter(String.valueOf(token)) == token
        range.resumeAfter(String.valueOf(range.end)) == range.end
    }

    @Unroll
    def "rejects cursor '#cursor'"() {
        given:
        def range = TokenRange.forSegment(1, 4)

        when:
        range.resumeAfter(cursor.replace('START', String.valueOf(range.start))
                .replace('PAST_END', String.valueOf(range.end + 1)))

        then:
        thrown(IllegalArgumentException)

        where:
        cursor << ['abc', '', 'START', 'PAST_END']
    }
}
