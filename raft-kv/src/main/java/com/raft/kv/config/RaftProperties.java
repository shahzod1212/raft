package com.raft.kv.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

@ConfigurationProperties(prefix = "raft")
public class RaftProperties {
    private String nodeId;
    private String selfUrl;
    private List<String> peers = new ArrayList<>();
    private String mode = "RAFT";
    private String role = "SER";
    private int electionTimeoutMinMs;
    private int electionTimeoutMaxMs;
    private int heartbeatMs;
    private int writeTimeoutMs;
    private int lorElectionDelayMs;
    private int applyDelayMs = 10;
    private int snapshotThreshold;
    private String dataDir = "data";
    private boolean fsync = true;
    private boolean trace = true;
    private String stateStore = "rocksdb";
    private boolean stateSync = false;



    public String getNodeId() { return nodeId; }
    public void setNodeId(String nodeId) { this.nodeId = nodeId; }
    public String getSelfUrl() { return selfUrl; }
    public void setSelfUrl(String selfUrl) { this.selfUrl = selfUrl; }
    public List<String> getPeers() { return peers; }
    public void setPeers(List<String> peers) { this.peers = peers; }
    public String getMode() { return mode; }
    public void setMode(String mode) { this.mode = mode; }
    public String getRole() { return role; }
    public void setRole(String role) { this.role = role; }
    public int getElectionTimeoutMinMs() { return electionTimeoutMinMs; }
    public void setElectionTimeoutMinMs(int electionTimeoutMinMs) { this.electionTimeoutMinMs = electionTimeoutMinMs; }
    public int getElectionTimeoutMaxMs() { return electionTimeoutMaxMs; }
    public void setElectionTimeoutMaxMs(int electionTimeoutMaxMs) { this.electionTimeoutMaxMs = electionTimeoutMaxMs; }
    public int getHeartbeatMs() { return heartbeatMs; }
    public void setHeartbeatMs(int heartbeatMs) { this.heartbeatMs = heartbeatMs; }
    public int getWriteTimeoutMs() { return writeTimeoutMs; }
    public void setWriteTimeoutMs(int writeTimeoutMs) { this.writeTimeoutMs = writeTimeoutMs; }
    public int getLorElectionDelayMs() { return lorElectionDelayMs; }
    public void setLorElectionDelayMs(int lorElectionDelayMs) { this.lorElectionDelayMs = lorElectionDelayMs; }
    public int getApplyDelayMs() { return applyDelayMs; }
    public void setApplyDelayMs(int applyDelayMs) { this.applyDelayMs = applyDelayMs; }
    public int getSnapshotThreshold() { return snapshotThreshold; }
    public void setSnapshotThreshold(int snapshotThreshold) { this.snapshotThreshold = snapshotThreshold; }
    public String getDataDir() { return dataDir; }
    public void setDataDir(String dataDir) { this.dataDir = dataDir; }
    public boolean isFsync() { return fsync; }
    public void setFsync(boolean fsync) { this.fsync = fsync; }
    public boolean isTrace() { return trace; }
    public void setTrace(boolean trace) { this.trace = trace; }
    public String getStateStore() { return stateStore; }
    public void setStateStore(String stateStore) { this.stateStore = stateStore; }
    public boolean isStateSync() { return stateSync; }
    public void setStateSync(boolean stateSync) { this.stateSync = stateSync; }
}