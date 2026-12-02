package com.raft.kv.model;

public enum Outcome { OK, NOT_LEADER, NOT_READY, TIMEOUT, LOG_ONLY }