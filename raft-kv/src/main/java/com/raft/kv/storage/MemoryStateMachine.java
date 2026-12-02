package com.raft.kv.storage;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

public class MemoryStateMachine implements StateMachine {
    private final Map<String, String> map = new HashMap<>();
    private long applied = 0;
    private long count = 0;
    private long nanos = 0;

    public synchronized void apply(long index, String type, String key, String value) {
        long t0 = System.nanoTime();
        if ("PUT".equals(type)) {
            map.put(key, value);
        } else if ("DELETE".equals(type)) {
            map.remove(key);
        }
        applied = index;
        count++;
        nanos += System.nanoTime() - t0;
    }

    public synchronized String get(String key) { return map.get(key); }

    public synchronized long lastApplied() { return applied; }

    public synchronized Map<String, String> dump(int limit) {
        Map<String, String> out = new TreeMap<>();
        for (Map.Entry<String, String> e : new TreeMap<>(map).entrySet()) {
            if (out.size() >= limit) {
                break;
            }
            out.put(e.getKey(), e.getValue());
        }
        return out;
    }
    public synchronized void restore(long index, Map<String, String> data) {
        map.clear();
        map.putAll(data);
        applied = index;
    }

    public synchronized long keyCount() { return map.size(); }

    public long bytesWritten() { return 0; }

    public synchronized long applyNanos() { return nanos; }

    public synchronized long applyCount() { return count; }

    public long sizeOnDisk() { return 0; }

    public void close() {}
}