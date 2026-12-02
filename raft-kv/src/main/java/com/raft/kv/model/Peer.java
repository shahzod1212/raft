package com.raft.kv.model;

public record Peer(String id, String url, String role) {}