package com.raft.kv.core;

import com.raft.kv.config.RaftProperties;
import com.raft.kv.model.ReadResult;
import com.raft.kv.model.Outcome;
import com.raft.kv.model.Role;
import com.raft.kv.model.WriteResult;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RaftNodeReadSafetyTests {
    @TempDir
    Path tempDir;

    private HttpServer peer;
    private RaftNode node;

    @AfterEach
    void closeResources() {
        if (peer != null) {
            peer.stop(0);
        }
        if (node != null) {
            node.shutdown();
        }
    }

    @Test
    void readSucceedsAfterMajorityConfirmsCurrentTerm() throws IOException {
        startPeer(true);

        node = newLeader(List.of(peerUrl(), peerUrl()));

        ReadResult result = node.read("missing");

        assertEquals(Outcome.OK, result.outcome());
        assertTrue(((Number) node.metrics().get("raftPayloadBytesSent")).longValue() > 0);
        assertEquals(1L, node.metrics().get("readLatencyCount"));
    }

    @Test
    void readTimesOutWhenNoMajorityConfirmsCurrentTerm() throws IOException {
        startPeer(false);

        node = newLeader(List.of(peerUrl(), peerUrl()));

        ReadResult result = node.read("missing");

        assertEquals(Outcome.TIMEOUT, result.outcome());
    }

    @Test
    void logOnlyReplicaNeverServesReads() {
        node = newNode("ALO", "LOR", List.of());
        setField(node, "role", Role.LEADER);

        assertEquals(Outcome.LOG_ONLY, node.read("missing").outcome());
    }

    @Test
    void raftDaDelaysApplyWithoutBlockingCommitProgress() {
        node = newNode("RAFT-DA", "SER", List.of(), 100);
        setField(node, "role", Role.LEADER);
        setField(node, "currentTerm", 1L);
        long started = System.nanoTime();

        WriteResult result = node.write("PUT", "sample", "value");

        assertEquals(Outcome.OK, result.outcome());
        assertTrue(System.nanoTime() - started >= TimeUnit.MILLISECONDS.toNanos(100));
        assertEquals("value", node.read("sample").value());
    }

    private void startPeer(boolean accepts) throws IOException {
        peer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        peer.createContext("/raft/append", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] body = ("{\"term\":1,\"success\":" + accepts + ",\"lastLogIndex\":0}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        peer.start();
    }

    private RaftNode newLeader(List<String> peers) {
        RaftNode result = newNode("RAFT", "SER", peers);
        setField(result, "role", Role.LEADER);
        setField(result, "currentTerm", 1L);
        return result;
    }

    private RaftNode newNode(String mode, String role, List<String> peers) {
        return newNode(mode, role, peers, 10);
    }

    private RaftNode newNode(String mode, String role, List<String> peers, int applyDelayMs) {
        RaftProperties properties = new RaftProperties();
        properties.setNodeId("test-node");
        properties.setSelfUrl("http://localhost:0");
        properties.setPeers(peers);
        properties.setMode(mode);
        properties.setRole(role);
        properties.setStateStore("memory");
        properties.setDataDir(tempDir.resolve("node").toString());
        properties.setWriteTimeoutMs(500);
        properties.setApplyDelayMs(applyDelayMs);
        return new RaftNode(properties);
    }

    private String peerUrl() {
        return "http://localhost:" + peer.getAddress().getPort();
    }

    private static void setField(RaftNode node, String name, Object value) {
        try {
            var field = RaftNode.class.getDeclaredField(name);
            field.setAccessible(true);
            field.set(node, value);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Could not set test state " + name, e);
        }
    }
}
