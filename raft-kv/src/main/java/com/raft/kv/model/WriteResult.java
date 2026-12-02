package com.raft.kv.model;

public record WriteResult(Outcome outcome, long index) {}