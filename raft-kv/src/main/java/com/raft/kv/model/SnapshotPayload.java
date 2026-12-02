package com.raft.kv.model;

import java.util.Map;

public record SnapshotPayload(long lastIncludedIndex, long lastIncludedTerm, Map<String, String> data) {}