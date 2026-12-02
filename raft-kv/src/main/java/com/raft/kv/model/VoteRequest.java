package com.raft.kv.model;

public record VoteRequest(long term, String candidateId, long lastLogIndex, long lastLogTerm) {}