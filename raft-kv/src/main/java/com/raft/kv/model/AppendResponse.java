package com.raft.kv.model;

public record AppendResponse(long term, boolean success, long lastLogIndex) {}