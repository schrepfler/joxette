package com.joxette.recording;

/** Builds {@link IndexRowCounts} for tests outside the recording package (its mutators are package-private). */
public final class IndexRowCountsTestSupport {

    private IndexRowCountsTestSupport() {}

    /** Counts that say the given general rows were stored with non-NULL metadata. */
    public static IndexRowCounts generalStored(int... rows) {
        IndexRowCounts counts = new IndexRowCounts();
        for (int i : rows) counts.generalRowStored(i);
        return counts;
    }
}
