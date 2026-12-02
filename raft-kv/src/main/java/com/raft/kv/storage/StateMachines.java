package com.raft.kv.storage;

import com.raft.kv.config.RaftProperties;

import java.nio.file.Path;

public final class StateMachines {
    private StateMachines() {}

    public static StateMachine create(RaftProperties props, Path nodeDir) {
        Path dir = nodeDir.resolve("state");
        switch (props.getStateStore().toLowerCase()) {
            case "rocksdb":
                return new RocksStateMachine(dir, props.isStateSync());
            case "file":
                return new FileStateMachine(dir, props.isStateSync());
            case "memory":
                return new MemoryStateMachine();
            default:
                throw new IllegalArgumentException("raft.state-store must be rocksdb, file or memory");
        }
    }

    public static StateMachine memory() {
        return new MemoryStateMachine();
    }
}