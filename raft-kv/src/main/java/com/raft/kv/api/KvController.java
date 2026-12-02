package com.raft.kv.api;

import com.raft.kv.core.RaftNode;
import com.raft.kv.model.ReadResult;
import com.raft.kv.model.WriteResult;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/kv")
public class KvController {
    private final RaftNode node;

    public KvController(RaftNode node) {
        this.node = node;
    }

    @PutMapping("/{key}")
    public ResponseEntity<Map<String, Object>> put(@PathVariable String key,
                                                   @RequestParam String value,
                                                   HttpServletRequest request) {
        WriteResult result = node.write("PUT", key, value);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("key", key);
        body.put("value", value);
        return writeResponse(result, body, request);
    }

    @DeleteMapping("/{key}")
    public ResponseEntity<Map<String, Object>> delete(@PathVariable String key, HttpServletRequest request) {
        WriteResult result = node.write("DELETE", key, null);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("key", key);
        body.put("deleted", true);
        return writeResponse(result, body, request);
    }

    @GetMapping("/{key}")
    public ResponseEntity<Map<String, Object>> get(@PathVariable String key, HttpServletRequest request) {
        ReadResult result = node.read(key);
        switch (result.outcome()) {
            case NOT_LEADER:
                return redirect(request);
            case NOT_READY:
                return error(HttpStatus.SERVICE_UNAVAILABLE, "leader not ready yet, retry");
            case LOG_ONLY:
                return error(HttpStatus.SERVICE_UNAVAILABLE, "leader is a log-only replica, leadership transfer pending, retry");
            case TIMEOUT:
                return error(HttpStatus.SERVICE_UNAVAILABLE, "read could not complete safely in time");
            default:
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("key", key);
                if (!result.found()) {
                    body.put("found", false);
                    return ResponseEntity.status(HttpStatus.NOT_FOUND).body(body);
                }
                body.put("value", result.value());
                body.put("found", true);
                return ResponseEntity.ok(body);
        }
    }

    private ResponseEntity<Map<String, Object>> writeResponse(WriteResult result, Map<String, Object> body,
                                                              HttpServletRequest request) {
        switch (result.outcome()) {
            case NOT_LEADER:
                return redirect(request);
            case LOG_ONLY:
                return error(HttpStatus.SERVICE_UNAVAILABLE, "leader is a log-only replica, leadership transfer pending, retry");
            case TIMEOUT:
                return error(HttpStatus.SERVICE_UNAVAILABLE, "write was not committed in time");
            default:
                body.put("index", result.index());
                return ResponseEntity.ok(body);
        }
    }

    private ResponseEntity<Map<String, Object>> redirect(HttpServletRequest request) {
        String leader = node.leaderUrl();
        if (leader == null) {
            return error(HttpStatus.SERVICE_UNAVAILABLE, "no leader known yet, retry");
        }
        String query = request.getQueryString();
        String location = leader + request.getRequestURI() + (query == null ? "" : "?" + query);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("redirectTo", location);
        return ResponseEntity.status(HttpStatus.TEMPORARY_REDIRECT)
                .header(HttpHeaders.LOCATION, location)
                .body(body);
    }

    private ResponseEntity<Map<String, Object>> error(HttpStatus status, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", message);
        return ResponseEntity.status(status).body(body);
    }
}