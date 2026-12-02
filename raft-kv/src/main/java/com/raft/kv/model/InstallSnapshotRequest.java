package com.raft.kv.model;

import java.util.Map;

public record InstallSnapshotRequest(long term, String leaderId, String leaderUrl, long lastIncludedIndex,
                                     long lastIncludedTerm, Map<String, String> data) {}