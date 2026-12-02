package com.raft.kv.model;

public record VoteResponse(long term, boolean voteGranted) {}