package com.raft.kv.model;

public record ReadResult(Outcome outcome, String value, boolean found) {}