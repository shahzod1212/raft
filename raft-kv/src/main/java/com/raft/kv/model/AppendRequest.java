package com.raft.kv.model;

import java.util.List;

public record AppendRequest(long term, String leaderId, String leaderUrl, long prevLogIndex,
                            long prevLogTerm, List<LogEntry> entries, long leaderCommit,
                            long leaderSnapshotIndex) {}