package com.workshop.api;

/**
 * Determines which messages a consumer can read.
 * 
 * - FetchLogEnd: Read all messages including uncommitted (for debugging)
 * - FetchHighWatermark: Read only messages replicated to all ISRs (normal consumer behavior)
 * - FetchTxnCommitted: Read only transactionally committed messages (for transactional consumers)
 */
public enum FetchIsolation {
    FetchLogEnd,
    FetchHighWatermark,
    FetchTxnCommitted
}

