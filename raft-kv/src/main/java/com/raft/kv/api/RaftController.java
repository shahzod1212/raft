package com.raft.kv.api;

import com.raft.kv.core.RaftNode;
import com.raft.kv.model.AppendRequest;
import com.raft.kv.model.AppendResponse;
import com.raft.kv.model.InstallSnapshotRequest;
import com.raft.kv.model.SnapshotPayload;
import com.raft.kv.model.VoteRequest;
import com.raft.kv.model.VoteResponse;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/raft")
public class RaftController {
    private final RaftNode node;

    public RaftController(RaftNode node) {
        this.node = node;
    }

    @PostMapping("/vote")
    public VoteResponse vote(@RequestBody VoteRequest req) {
        node.recordRaftPayloadReceived(req);
        VoteResponse response = node.handleRequestVote(req);
        node.recordRaftPayloadSent(response);
        return response;
    }

    @PostMapping("/append")
    public AppendResponse append(@RequestBody AppendRequest req) {
        node.recordRaftPayloadReceived(req);
        AppendResponse response = node.handleAppendEntries(req);
        node.recordRaftPayloadSent(response);
        return response;
    }

    @PostMapping("/install-snapshot")
    public AppendResponse installSnapshot(@RequestBody InstallSnapshotRequest req) {
        node.recordRaftPayloadReceived(req);
        AppendResponse response = node.handleInstallSnapshot(req);
        node.recordRaftPayloadSent(response);
        return response;
    }

    @GetMapping("/snapshot")
    public ResponseEntity<SnapshotPayload> snapshot() {
        SnapshotPayload p = node.snapshotForTransfer();
        if (p == null) {
            return ResponseEntity.noContent().build();
        }
        node.recordRaftPayloadSent(p);
        return ResponseEntity.ok(p);
    }

    @GetMapping("/snapshot/info")
    public Map<String, Object> snapshotInfo() {
        return node.snapshotInfo();
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        return node.status();
    }

    @GetMapping("/store")
    public Map<String, Object> store() {
        return node.storeSnapshot();
    }

    @GetMapping("/log")
    public Map<String, Object> log(@RequestParam(defaultValue = "1") long from,
                                   @RequestParam(defaultValue = "200") int limit) {
        return node.logView(from, limit);
    }

    @GetMapping("/metrics")
    public Map<String, Object> metrics() {
        return node.metrics();
    }

    @GetMapping("/events")
    public List<Map<String, Object>> events() {
        return node.eventsSnapshot();
    }

    @PostMapping("/admin/crash")
    public Map<String, Object> crash() {
        return node.crash();
    }

    @PostMapping("/admin/recover")
    public Map<String, Object> recover() {
        return node.recover();
    }
}