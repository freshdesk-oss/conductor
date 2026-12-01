package com.netflix.conductor.scylla.util;

import java.math.BigInteger;

/**
 * A slice of the Murmur3 token ring, from {@code start} (exclusive) to {@code end} (inclusive).
 *
 * <p>Murmur3 tokens run from {@link Long#MIN_VALUE} to {@link Long#MAX_VALUE}, and no key hashes
 * to {@link Long#MIN_VALUE}. Splitting that range into equal segments lets several workers scan the
 * table in parallel without overlap.
 */
public final class TokenRange {

    private static final BigInteger RING_START = BigInteger.valueOf(Long.MIN_VALUE);
    private static final BigInteger RING_SIZE = BigInteger.ONE.shiftLeft(64);

    private final long start;
    private final long end;

    private TokenRange(long start, long end) {
        this.start = start;
        this.end = end;
    }

    /**
     * @param segment zero-based segment index
     * @param segments total number of segments
     * @return the token range covered by {@code segment}
     */
    public static TokenRange forSegment(int segment, int segments) {
        if (segments < 1 || segment < 0 || segment >= segments) {
            throw new IllegalArgumentException(
                    "Invalid segment " + segment + " of " + segments + " segments");
        }
        long start = boundary(segment, segments);
        long end = segment == segments - 1 ? Long.MAX_VALUE : boundary(segment + 1, segments);
        return new TokenRange(start, end);
    }

    private static long boundary(int index, int segments) {
        return RING_START
                .add(
                        RING_SIZE
                                .multiply(BigInteger.valueOf(index))
                                .divide(BigInteger.valueOf(segments)))
                .longValueExact();
    }

    /**
     * Turns a cursor from a previous page into the token to resume after.
     *
     * @param cursor the last token read, as a decimal string, or null to start the segment
     * @return the exclusive lower bound for the next query
     * @throws IllegalArgumentException if the cursor is not a number or not inside this range
     */
    public long resumeAfter(String cursor) {
        if (cursor == null) {
            return start;
        }
        long token;
        try {
            token = Long.parseLong(cursor);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("cursor must be a token returned by a previous page");
        }
        if (token <= start || token > end) {
            throw new IllegalArgumentException("cursor " + cursor + " is outside the segment");
        }
        return token;
    }

    /** Exclusive lower bound. */
    public long getStart() {
        return start;
    }

    /** Inclusive upper bound. */
    public long getEnd() {
        return end;
    }
}
