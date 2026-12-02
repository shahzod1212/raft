package com.raft.kv.storage;

import java.util.Map;

public interface StateMachine {
    void apply(long index, String type, String key, String value);
    void restore(long index, Map<String, String> data);
    String get(String key);
    long lastApplied();
    Map<String, String> dump(int limit);
    long keyCount();
    long bytesWritten();
    long applyNanos();
    long applyCount();
    long sizeOnDisk();
    void close();
}