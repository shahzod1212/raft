package com.raft.kv.core;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class RaftScheduler {
    private final RaftNode node;

    public RaftScheduler(RaftNode node) {
        this.node = node;
    }

    @Scheduled(fixedDelay = 50)
    public void tick() {
        node.tick();
    }
}