package com.raft.kv.model;

public record LogEntry(long term, String type, String key, String value) {}