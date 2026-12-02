package com.raft.kv.core;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.raft.kv.config.RaftProperties;
import com.raft.kv.model.AppendRequest;
import com.raft.kv.model.AppendResponse;
import com.raft.kv.model.InstallSnapshotRequest;
import com.raft.kv.model.LogEntry;
import com.raft.kv.model.Outcome;
import com.raft.kv.model.Peer;
import com.raft.kv.model.ReadResult;
import com.raft.kv.model.Role;
import com.raft.kv.model.SnapshotPayload;
import com.raft.kv.model.VoteRequest;
import com.raft.kv.model.VoteResponse;
import com.raft.kv.model.WriteResult;
import com.raft.kv.storage.MetaStore;
import com.raft.kv.storage.RaftLog;
import com.raft.kv.storage.SnapshotStore;
import com.raft.kv.storage.StateMachine;
import com.raft.kv.storage.StateMachines;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

@Component
public class RaftNode {
    private static final Logger LOG = LoggerFactory.getLogger(RaftNode.class);
    private static final int MAX_BATCH = 100;
    private static final int LATENCY_WINDOW_SIZE = 4096;

    private record Waiter(long term, CompletableFuture<Boolean> future) {}

    private record Cached(long index, long term, Map<String, String> data) {}

    private final RaftProperties props;
    private final RestClient client;
    private final RestClient snapshotClient;
    private final ObjectMapper metricsMapper = new ObjectMapper();
    private final ThreadMXBean threadMxBean = ManagementFactory.getThreadMXBean();
    private final com.sun.management.OperatingSystemMXBean osMxBean =
            ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean bean
                    ? bean : null;
    private final MetaStore meta;
    private final RaftLog raftLog;
    private final SnapshotStore snapshotStore;
    private final StateMachine stateMachine;
    private final Path dataPath;
    private final List<Peer> peers = new ArrayList<>();
    private final String mode;
    private final String nodeRole;
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final Map<String, Integer> inFlight = new HashMap<>();
    private final Map<Long, Waiter> waiters = new HashMap<>();
    private final Deque<Map<String, Object>> events = new ArrayDeque<>();
    private final LatencyRecorder readLatency = new LatencyRecorder();
    private final LatencyRecorder writeLatency = new LatencyRecorder();
    private final LongAdder raftPayloadBytesSent = new LongAdder();
    private final LongAdder raftPayloadBytesReceived = new LongAdder();
    private final LongAdder readCpuNanos = new LongAdder();
    private final LongAdder writeCpuNanos = new LongAdder();
    private final LongAdder applyCpuNanos = new LongAdder();
    private final LongAdder raftCpuNanos = new LongAdder();

    private long currentTerm = 0;
    private String votedFor = null;
    private Role role = Role.FOLLOWER;
    private String leaderId = null;
    private String leaderUrl = null;
    private long commitIndex = 0;
    private long lastApplied = 0;
    private long processed = 0;
    private long noopIndex = 0;
    private long electionDeadline;
    private long lastHeartbeat = 0;
    private boolean paused = false;
    private volatile boolean shutdownRequested = false;
    private Cached cache = null;
    private boolean snapshotFetching = false;
    private long snapshotsCreated = 0;
    private long snapshotsInstalled = 0;
    private Thread delayedApplyWorker;

    public RaftNode(RaftProperties props) {
        this.props = props;
        this.mode = props.getMode().toUpperCase();
        this.nodeRole = props.getRole().toUpperCase();
        if (!mode.equals("RAFT") && !mode.equals("RAFT-DA") && !mode.equals("ALO")) {
            throw new IllegalArgumentException("raft.mode must be RAFT, RAFT-DA or ALO");
        }
        if (mode.equals("RAFT-DA") && props.getApplyDelayMs() <= 0) {
            throw new IllegalArgumentException("raft.apply-delay-ms must be greater than zero in RAFT-DA mode");
        }
        if (!nodeRole.equals("SER") && !nodeRole.equals("LOR")) {
            throw new IllegalArgumentException("raft.role must be SER or LOR");
        }
        for (String raw : props.getPeers()) {
            peers.add(parsePeer(raw));
        }
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(300);
        factory.setReadTimeout(300);
        this.client = RestClient.builder().requestFactory(factory).build();
        SimpleClientHttpRequestFactory bigFactory = new SimpleClientHttpRequestFactory();
        bigFactory.setConnectTimeout(500);
        bigFactory.setReadTimeout(15000);
        this.snapshotClient = RestClient.builder().requestFactory(bigFactory).build();
        Path dir = Paths.get(props.getDataDir(), props.getNodeId());
        this.dataPath = dir;
        this.meta = new MetaStore(dir, props.isFsync());
        this.raftLog = new RaftLog(dir, props.isFsync());
        this.snapshotStore = new SnapshotStore(dir, props.isFsync());
        this.stateMachine = executesState() ? StateMachines.create(props, dir) : StateMachines.memory();
        recoverFromSnapshot();
        this.currentTerm = meta.term();
        this.votedFor = meta.votedFor();
        resetElectionTimer();
        LOG.info("{} started: mode={} role={} state-store={} applied={} snapshot={} peers={}", props.getNodeId(), mode,
                nodeRole, executesState() ? props.getStateStore() : "none", lastApplied, raftLog.snapshotIndex(), peers);
        if (currentTerm > 0 || raftLog.lastIndex() > 0) {
            LOG.info("{} loaded term {} and log up to index {} (log starts after {}) from {}", props.getNodeId(),
                    currentTerm, raftLog.lastIndex(), raftLog.snapshotIndex(), dir.toAbsolutePath());
            addEvent("LOAD", currentTerm, props.getNodeId() + " loaded its log up to index " + raftLog.lastIndex() + " from disk");
        }
        if (delayedApplyEnabled()) {
            delayedApplyWorker = Thread.ofVirtual().name("raft-delayed-apply-" + props.getNodeId())
                    .start(this::delayedApplyLoop);
        }
    }

    public void tick() {
        long now = System.currentTimeMillis();
        boolean elect = false;
        boolean beat = false;
        synchronized (this) {
            if (paused) {
                return;
            }
            if (role == Role.LEADER) {
                if (now - lastHeartbeat >= props.getHeartbeatMs()) {
                    lastHeartbeat = now;
                    beat = true;
                }
            } else if (now >= electionDeadline) {
                elect = true;
            }
        }
        if (elect) {
            startElection();
        }
        if (beat) {
            replicateAll(false);
        }
    }

    public synchronized VoteResponse handleRequestVote(VoteRequest req) {
        ensureAlive();
        boolean dirty = false;
        if (req.term() > currentTerm) {
            currentTerm = req.term();
            votedFor = null;
            role = Role.FOLLOWER;
            notifyAll();
            dirty = true;
        }
        boolean grant = req.term() == currentTerm
                && (votedFor == null || votedFor.equals(req.candidateId()))
                && candidateLogUpToDate(req);
        if (grant) {
            votedFor = req.candidateId();
            dirty = true;
            resetElectionTimer();
            LOG.info("{} voted for {} in term {}", props.getNodeId(), req.candidateId(), currentTerm);
            addEvent("VOTE", currentTerm, props.getNodeId() + " voted for " + req.candidateId());
        }
        if (dirty) {
            persistMeta();
        }
        return new VoteResponse(currentTerm, grant);
    }

    public synchronized AppendResponse handleAppendEntries(AppendRequest req) {
        ensureAlive();
        if (req.term() < currentTerm) {
            return new AppendResponse(currentTerm, false, raftLog.lastIndex());
        }
        if (req.term() > currentTerm) {
            currentTerm = req.term();
            votedFor = null;
            persistMeta();
        }
        role = Role.FOLLOWER;
        notifyAll();
        if (!req.leaderId().equals(leaderId)) {
            LOG.info("{} now follows leader {} in term {}", props.getNodeId(), req.leaderId(), currentTerm);
            addEvent("FOLLOW", currentTerm, props.getNodeId() + " now follows " + req.leaderId());
        }
        leaderId = req.leaderId();
        leaderUrl = req.leaderUrl();
        resetElectionTimer();

        long prev = req.prevLogIndex();
        long base = raftLog.snapshotIndex();
        List<LogEntry> entries = req.entries() == null ? List.of() : req.entries();
        if (prev < base) {
            long skip = base - prev;
            entries = skip >= entries.size() ? List.of() : entries.subList((int) skip, entries.size());
            prev = base;
        }
        if (prev > raftLog.lastIndex() || (prev > base && raftLog.termAt(prev) != req.prevLogTerm())) {
            return new AppendResponse(currentTerm, false, raftLog.lastIndex());
        }
        List<LogEntry> toAppend = new ArrayList<>();
        long index = prev;
        for (LogEntry e : entries) {
            index++;
            if (toAppend.isEmpty() && index <= raftLog.lastIndex()) {
                if (raftLog.termAt(index) != e.term()) {
                    trace("TRUNCATE from idx=%d (conflict with leader)", index);
                    raftLog.truncateFrom(index);
                    toAppend.add(e);
                }
            } else {
                toAppend.add(e);
            }
        }
        long firstNew = raftLog.lastIndex() + 1;
        raftLog.appendAll(toAppend);
        for (int i = 0; i < toAppend.size(); i++) {
            trace("APPEND idx=%d term=%d %s", firstNew + i, toAppend.get(i).term(), describe(toAppend.get(i)));
        }
        if (req.leaderCommit() > commitIndex) {
            commitIndex = Math.min(req.leaderCommit(), index);
            trace("COMMIT up to idx=%d", commitIndex);
            applyCommitted();
        }
        maybeFetchSnapshot(req.leaderSnapshotIndex());
        return new AppendResponse(currentTerm, true, raftLog.lastIndex());
    }

    public synchronized AppendResponse handleInstallSnapshot(InstallSnapshotRequest req) {
        ensureAlive();
        if (req.term() < currentTerm) {
            return new AppendResponse(currentTerm, false, raftLog.lastIndex());
        }
        if (req.term() > currentTerm) {
            currentTerm = req.term();
            votedFor = null;
            persistMeta();
        }
        role = Role.FOLLOWER;
        notifyAll();
        leaderId = req.leaderId();
        leaderUrl = req.leaderUrl();
        resetElectionTimer();
        installSnapshotLocal(req.lastIncludedIndex(), req.lastIncludedTerm(), req.data());
        return new AppendResponse(currentTerm, true, raftLog.lastIndex());
    }

    public WriteResult write(String type, String key, String value) {
        long cpuStart = currentThreadCpuTime();
        long started = System.nanoTime();
        try {
            return writeInternal(type, key, value);
        } finally {
            writeLatency.record(System.nanoTime() - started);
            recordCpu(writeCpuNanos, cpuStart);
        }
    }

    private WriteResult writeInternal(String type, String key, String value) {
        final long index;
        final Waiter waiter;
        synchronized (this) {
            ensureAlive();
            if (role != Role.LEADER) {
                return new WriteResult(Outcome.NOT_LEADER, 0);
            }
            if (!executesState()) {
                return new WriteResult(Outcome.LOG_ONLY, 0);
            }
            LogEntry entry = new LogEntry(currentTerm, type, key, value);
            raftLog.append(entry);
            index = raftLog.lastIndex();
            trace("APPEND idx=%d term=%d %s", index, currentTerm, describe(entry));
            waiter = new Waiter(currentTerm, new CompletableFuture<>());
            waiters.put(index, waiter);
            advanceCommitIndex();
        }
        replicateAll(true);
        try {
            boolean ok = waiter.future().get(props.getWriteTimeoutMs(), TimeUnit.MILLISECONDS);
            return new WriteResult(ok ? Outcome.OK : Outcome.NOT_LEADER, index);
        } catch (TimeoutException e) {
            synchronized (this) {
                waiters.remove(index);
            }
            return new WriteResult(Outcome.TIMEOUT, index);
        } catch (Exception e) {
            return new WriteResult(Outcome.TIMEOUT, index);
        }
    }

    public ReadResult read(String key) {
        long cpuStart = currentThreadCpuTime();
        long started = System.nanoTime();
        try {
            return readAfterQuorum(key);
        } finally {
            readLatency.record(System.nanoTime() - started);
            recordCpu(readCpuNanos, cpuStart);
        }
    }

    private ReadResult readAfterQuorum(String key) {
        final long term;
        final AppendRequest probe;
        synchronized (this) {
            ensureAlive();
            if (role != Role.LEADER) {
                return new ReadResult(Outcome.NOT_LEADER, null, false);
            }
            if (!executesState()) {
                return new ReadResult(Outcome.LOG_ONLY, null, false);
            }
            term = currentTerm;
            probe = new AppendRequest(currentTerm, props.getNodeId(), props.getSelfUrl(), 0, 0, List.of(),
                    commitIndex, raftLog.snapshotIndex());
        }

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(props.getWriteTimeoutMs());
        int majority = (peers.size() + 1) / 2 + 1;
        int confirmations = 1;
        int remaining = peers.size();
        LinkedBlockingQueue<Boolean> responses = new LinkedBlockingQueue<>();
        for (Peer peer : peers) {
            Thread.startVirtualThread(() -> confirmReadPeer(peer, probe, term, responses));
        }

        while (confirmations < majority && confirmations + remaining >= majority) {
            long waitNanos = deadline - System.nanoTime();
            if (waitNanos <= 0) {
                break;
            }
            try {
                Boolean confirmed = responses.poll(waitNanos, TimeUnit.NANOSECONDS);
                if (confirmed == null) {
                    break;
                }
                remaining--;
                if (confirmed) {
                    confirmations++;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new ReadResult(Outcome.TIMEOUT, null, false);
            }
        }
        if (confirmations < majority) {
            synchronized (this) {
                if (role != Role.LEADER || currentTerm != term) {
                    return new ReadResult(Outcome.NOT_LEADER, null, false);
                }
            }
            return new ReadResult(Outcome.TIMEOUT, null, false);
        }

        synchronized (this) {
            long readIndex = Math.max(commitIndex, noopIndex);
            while (!shutdownRequested && !paused && role == Role.LEADER && currentTerm == term
                    && (commitIndex < noopIndex || lastApplied < readIndex)) {
                long waitNanos = deadline - System.nanoTime();
                if (waitNanos <= 0) {
                    return new ReadResult(Outcome.TIMEOUT, null, false);
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(this, waitNanos);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return new ReadResult(Outcome.TIMEOUT, null, false);
                }
            }
            ensureAlive();
            if (role != Role.LEADER || currentTerm != term) {
                return new ReadResult(Outcome.NOT_LEADER, null, false);
            }
            if (commitIndex < noopIndex || lastApplied < readIndex) {
                return new ReadResult(Outcome.TIMEOUT, null, false);
            }
            String value = stateMachine.get(key);
            return new ReadResult(Outcome.OK, value, value != null);
        }
    }

    private void confirmReadPeer(Peer peer, AppendRequest probe, long term, LinkedBlockingQueue<Boolean> responses) {
        long cpuStart = currentThreadCpuTime();
        boolean confirmed = false;
        try {
            raftPayloadBytesSent.add(payloadSize(probe));
            AppendResponse response = client.post()
                    .uri(peer.url() + "/raft/append")
                    .body(probe)
                    .retrieve()
                    .body(AppendResponse.class);
            if (response != null) {
                raftPayloadBytesReceived.add(payloadSize(response));
                if (response.term() > term) {
                    synchronized (this) {
                        if (response.term() > currentTerm) {
                            stepDown(response.term());
                        }
                    }
                } else {
                    confirmed = response.term() == term && response.success();
                }
            }
        } catch (Exception e) {
            LOG.debug("read quorum confirmation from {} failed: {}", peer.url(), e.getMessage());
        } finally {
            recordCpu(raftCpuNanos, cpuStart);
            responses.offer(confirmed);
        }
    }

    public synchronized String leaderUrl() {
        return leaderUrl;
    }

    public synchronized String leaderId() {
        return leaderId;
    }

    public synchronized SnapshotPayload snapshotForTransfer() {
        ensureAlive();
        SnapshotStore.Meta m = snapshotStore.meta();
        if (m == null) {
            return null;
        }
        if (cache != null && cache.index() == m.lastIncludedIndex()) {
            return new SnapshotPayload(cache.index(), cache.term(), cache.data());
        }
        return new SnapshotPayload(m.lastIncludedIndex(), m.lastIncludedTerm(), snapshotStore.readData());
    }

    public synchronized Map<String, Object> status() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("nodeId", props.getNodeId());
        s.put("term", currentTerm);
        s.put("role", role);
        s.put("votedFor", votedFor);
        s.put("leaderId", leaderId);
        s.put("logSize", raftLog.lastIndex());
        s.put("commitIndex", commitIndex);
        s.put("lastApplied", lastApplied);
        s.put("snapshotIndex", raftLog.snapshotIndex());
        s.put("paused", paused);
        s.put("mode", mode);
        s.put("nodeRole", nodeRole);
        return s;
    }

    public synchronized Map<String, Object> storeSnapshot() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("nodeId", props.getNodeId());
        s.put("mode", mode);
        s.put("nodeRole", nodeRole);
        s.put("commitIndex", commitIndex);
        s.put("lastApplied", lastApplied);
        s.put("logSize", raftLog.lastIndex());
        s.put("keyCount", stateMachine.keyCount());
        s.put("data", stateMachine.dump(1000));
        return s;
    }

    public synchronized Map<String, Object> logView(long from, int limit) {
        Map<String, Object> v = new LinkedHashMap<>();
        v.put("nodeId", props.getNodeId());
        v.put("state", role);
        v.put("nodeRole", nodeRole);
        v.put("mode", mode);
        v.put("term", currentTerm);
        v.put("lastIndex", raftLog.lastIndex());
        v.put("commitIndex", commitIndex);
        v.put("lastApplied", lastApplied);
        v.put("snapshotIndex", raftLog.snapshotIndex());
        List<Map<String, Object>> list = new ArrayList<>();
        long start = Math.max(Math.max(1, from), raftLog.snapshotIndex() + 1);
        long end = Math.min(raftLog.lastIndex(), start + limit - 1);
        for (long i = start; i <= end; i++) {
            LogEntry e = raftLog.get(i);
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("index", i);
            m.put("term", e.term());
            m.put("type", e.type());
            m.put("key", e.key());
            m.put("value", e.value());
            m.put("committed", i <= commitIndex);
            m.put("applied", executesState() && i <= lastApplied);
            list.add(m);
        }
        v.put("entries", list);
        return v;
    }

    public synchronized Map<String, Object> snapshotInfo() {
        SnapshotStore.Meta m = snapshotStore.meta();
        Map<String, Object> v = new LinkedHashMap<>();
        v.put("nodeId", props.getNodeId());
        v.put("nodeRole", nodeRole);
        v.put("mode", mode);
        v.put("state", role);
        v.put("holdsState", executesState());
        v.put("snapshotIndex", raftLog.snapshotIndex());
        v.put("snapshotTerm", raftLog.snapshotTerm());
        v.put("snapshotKeys", m == null ? 0 : m.keys());
        v.put("snapshotBytes", snapshotStore.fileSize());
        v.put("firstLogIndex", raftLog.snapshotIndex() + 1);
        v.put("lastIndex", raftLog.lastIndex());
        v.put("logEntries", raftLog.lastIndex() - raftLog.snapshotIndex());
        v.put("snapshotsCreated", snapshotsCreated);
        v.put("snapshotsInstalled", snapshotsInstalled);
        return v;
    }

    public synchronized Map<String, Object> metrics() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("nodeId", props.getNodeId());
        m.put("mode", mode);
        m.put("nodeRole", nodeRole);
        m.put("stateStore", executesState() ? props.getStateStore() : "none");
        m.put("logBytesWritten", raftLog.bytesWritten());
        m.put("logSizeOnDisk", fileSize(dataPath.resolve("log.dat")));
        m.put("stateBytesWritten", stateMachine.bytesWritten());
        m.put("stateSizeOnDisk", stateMachine.sizeOnDisk());
        m.put("snapshotBytesWritten", snapshotStore.bytesWritten());
        m.put("snapshotSizeOnDisk", snapshotStore.fileSize());
        m.put("snapshotsCreated", snapshotsCreated);
        m.put("snapshotsInstalled", snapshotsInstalled);
        m.put("applyCount", stateMachine.applyCount());
        m.put("applyMillis", stateMachine.applyNanos() / 1_000_000);
        m.put("raftPayloadBytesSent", raftPayloadBytesSent.sum());
        m.put("raftPayloadBytesReceived", raftPayloadBytesReceived.sum());
        readLatency.addMetrics(m, "read");
        writeLatency.addMetrics(m, "write");
        m.put("cpuThreadTimeSupported", threadMxBean.isCurrentThreadCpuTimeSupported());
        m.put("cpuThreadTimeEnabled", threadMxBean.isThreadCpuTimeEnabled());
        m.put("readCpuNanos", readCpuNanos.sum());
        m.put("writeCpuNanos", writeCpuNanos.sum());
        m.put("applyCpuNanos", applyCpuNanos.sum());
        m.put("raftCpuNanos", raftCpuNanos.sum());
        m.put("processCpuTimeNanos", osMxBean == null ? -1 : osMxBean.getProcessCpuTime());
        m.put("processCpuLoad", osMxBean == null ? -1.0 : osMxBean.getProcessCpuLoad());
        m.put("systemCpuLoad", osMxBean == null ? -1.0 : osMxBean.getCpuLoad());
        m.put("availableProcessors", Runtime.getRuntime().availableProcessors());
        return m;
    }

    public void recordRaftPayloadSent(Object payload) {
        raftPayloadBytesSent.add(payloadSize(payload));
    }

    public void recordRaftPayloadReceived(Object payload) {
        raftPayloadBytesReceived.add(payloadSize(payload));
    }

    public synchronized List<Map<String, Object>> eventsSnapshot() {
        return new ArrayList<>(events);
    }

    public synchronized Map<String, Object> crash() {
        if (!paused) {
            paused = true;
            notifyAll();
            LOG.info("{} crashed (simulated) in term {}", props.getNodeId(), currentTerm);
            addEvent("CRASH", currentTerm, props.getNodeId() + " crashed");
        }
        return status();
    }

    public synchronized Map<String, Object> recover() {
        if (paused) {
            paused = false;
            role = Role.FOLLOWER;
            leaderId = null;
            leaderUrl = null;
            resetElectionTimer();
            notifyAll();
            LOG.info("{} recovered as follower in term {}", props.getNodeId(), currentTerm);
            addEvent("RECOVER", currentTerm, props.getNodeId() + " recovered as follower");
        }
        return status();
    }

    @PreDestroy
    public void shutdown() {
        synchronized (this) {
            shutdownRequested = true;
            notifyAll();
        }
        if (delayedApplyWorker != null) {
            delayedApplyWorker.interrupt();
            boolean interrupted = false;
            while (delayedApplyWorker.isAlive()) {
                try {
                    delayedApplyWorker.join();
                } catch (InterruptedException e) {
                    interrupted = true;
                    delayedApplyWorker.interrupt();
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        stateMachine.close();
    }

    private void recoverFromSnapshot() {
        SnapshotStore.Meta sm = snapshotStore.meta();
        if (sm != null) {
            if (raftLog.snapshotIndex() < sm.lastIncludedIndex()) {
                raftLog.installSnapshot(sm.lastIncludedIndex(), sm.lastIncludedTerm());
            }
            if (executesState() && stateMachine.lastApplied() < sm.lastIncludedIndex()) {
                stateMachine.restore(sm.lastIncludedIndex(), snapshotStore.readData());
            }
        }
        lastApplied = executesState() ? stateMachine.lastApplied() : 0;
        processed = Math.max(lastApplied, raftLog.snapshotIndex());
        commitIndex = Math.max(raftLog.snapshotIndex(), lastApplied);
    }

    private static Peer parsePeer(String raw) {
        String[] parts = raw.trim().split("=", 3);
        if (parts.length == 3) {
            return new Peer(parts[0], parts[1], parts[2].toUpperCase());
        }
        return new Peer(raw.trim(), raw.trim(), "SER");
    }

    private static long fileSize(Path p) {
        try {
            return Files.size(p);
        } catch (IOException e) {
            return 0;
        }
    }

    private boolean executesState() {
        return !(mode.equals("ALO") && nodeRole.equals("LOR"));
    }

    private boolean delayedApplyEnabled() {
        return mode.equals("RAFT-DA") && props.getApplyDelayMs() > 0 && executesState();
    }

    private void trace(String format, Object... args) {
        if (props.isTrace()) {
            LOG.info(String.format(format, args));
        }
    }

    private static String describe(LogEntry e) {
        if (e.key() == null) {
            return e.type();
        }
        return e.type() + " " + e.key() + (e.value() == null ? "" : "=" + e.value());
    }

    private void startElection() {
        final long term;
        final long lastIndex;
        final long lastTerm;
        synchronized (this) {
            role = Role.CANDIDATE;
            notifyAll();
            currentTerm++;
            votedFor = props.getNodeId();
            leaderId = null;
            leaderUrl = null;
            persistMeta();
            resetElectionTimer();
            term = currentTerm;
            lastIndex = raftLog.lastIndex();
            lastTerm = raftLog.lastTerm();
            addEvent("ELECTION", term, props.getNodeId() + " started election");
        }
        LOG.info("{} started election for term {}", props.getNodeId(), term);
        VoteRequest req = new VoteRequest(term, props.getNodeId(), lastIndex, lastTerm);
        AtomicInteger votes = new AtomicInteger(1);
        int majority = (peers.size() + 1) / 2 + 1;
        for (Peer p : peers) {
            String url = p.url();
            Thread.startVirtualThread(() -> requestVote(url, req, votes, majority));
        }
    }

    private void requestVote(String peer, VoteRequest req, AtomicInteger votes, int majority) {
        long cpuStart = currentThreadCpuTime();
        try {
            raftPayloadBytesSent.add(payloadSize(req));
            VoteResponse resp = client.post()
                    .uri(peer + "/raft/vote")
                    .body(req)
                    .retrieve()
                    .body(VoteResponse.class);
            if (resp == null) {
                return;
            }
            raftPayloadBytesReceived.add(payloadSize(resp));
            synchronized (this) {
                if (paused) {
                    return;
                }
                if (resp.term() > currentTerm) {
                    stepDown(resp.term());
                    return;
                }
                if (role == Role.CANDIDATE && currentTerm == req.term() && resp.voteGranted()
                        && votes.incrementAndGet() >= majority) {
                    becomeLeader();
                }
            }
        } catch (Exception e) {
            LOG.debug("vote request to {} failed: {}", peer, e.getMessage());
        } finally {
            recordCpu(raftCpuNanos, cpuStart);
        }
    }

    private void replicateAll(boolean force) {
        for (Peer p : peers) {
            String url = p.url();
            Thread.startVirtualThread(() -> replicateTo(url, force));
        }
    }

    private void replicateTo(String peer, boolean force) {
        long cpuStart = currentThreadCpuTime();
        synchronized (this) {
            if (!force && inFlight.getOrDefault(peer, 0) > 0) {
                return;
            }
            inFlight.merge(peer, 1, Integer::sum);
        }
        try {
            replicateLoop(peer);
        } finally {
            synchronized (this) {
                inFlight.merge(peer, -1, Integer::sum);
            }
            recordCpu(raftCpuNanos, cpuStart);
        }
    }

    private void replicateLoop(String peer) {
        for (int attempt = 0; attempt < 50; attempt++) {
            AppendRequest req = null;
            InstallSnapshotRequest snap = null;
            synchronized (this) {
                if (paused || role != Role.LEADER) {
                    return;
                }
                if (nextIndex.get(peer) - 1 < raftLog.snapshotIndex()) {
                    snap = buildSnapshotRequest();
                    if (snap == null) {
                        return;
                    }
                } else {
                    req = buildRequest(peer);
                }
            }
            AppendResponse resp;
            try {
                if (snap != null) {
                    raftPayloadBytesSent.add(payloadSize(snap));
                    trace("SEND-SNAPSHOT to %s idx=%d", peer, snap.lastIncludedIndex());
                    resp = snapshotClient.post()
                            .uri(peer + "/raft/install-snapshot")
                            .body(snap)
                            .retrieve()
                            .body(AppendResponse.class);
                } else {
                    raftPayloadBytesSent.add(payloadSize(req));
                    resp = client.post()
                            .uri(peer + "/raft/append")
                            .body(req)
                            .retrieve()
                            .body(AppendResponse.class);
                }
            } catch (Exception e) {
                LOG.debug("replication to {} failed: {}", peer, e.getMessage());
                return;
            }
            if (resp == null) {
                return;
            }
            raftPayloadBytesReceived.add(payloadSize(resp));
            boolean again;
            synchronized (this) {
                if (paused) {
                    return;
                }
                if (resp.term() > currentTerm) {
                    stepDown(resp.term());
                    return;
                }
                long sentTerm = snap != null ? snap.term() : req.term();
                if (role != Role.LEADER || currentTerm != sentTerm) {
                    return;
                }
                if (snap != null) {
                    if (!resp.success()) {
                        return;
                    }
                    if (snap.lastIncludedIndex() > matchIndex.get(peer)) {
                        matchIndex.put(peer, snap.lastIncludedIndex());
                    }
                    nextIndex.put(peer, matchIndex.get(peer) + 1);
                    advanceCommitIndex();
                    again = nextIndex.get(peer) <= raftLog.lastIndex();
                } else if (resp.success()) {
                    long match = req.prevLogIndex() + req.entries().size();
                    if (match > matchIndex.get(peer)) {
                        matchIndex.put(peer, match);
                    }
                    nextIndex.put(peer, matchIndex.get(peer) + 1);
                    advanceCommitIndex();
                    again = nextIndex.get(peer) <= raftLog.lastIndex();
                } else {
                    long prev = req.prevLogIndex();
                    long next = resp.lastLogIndex() < prev ? resp.lastLogIndex() + 1 : prev;
                    nextIndex.put(peer, Math.max(1, next));
                    again = true;
                }
            }
            if (!again) {
                return;
            }
        }
    }

    private AppendRequest buildRequest(String peer) {
        long next = nextIndex.get(peer);
        long prev = next - 1;
        long prevTerm = raftLog.termAt(prev);
        long to = Math.min(raftLog.lastIndex(), prev + MAX_BATCH);
        List<LogEntry> entries = raftLog.slice(prev + 1, to);
        return new AppendRequest(currentTerm, props.getNodeId(), props.getSelfUrl(), prev, prevTerm, entries,
                commitIndex, raftLog.snapshotIndex());
    }

    private InstallSnapshotRequest buildSnapshotRequest() {
        SnapshotPayload p = snapshotForTransfer();
        if (p == null) {
            return null;
        }
        return new InstallSnapshotRequest(currentTerm, props.getNodeId(), props.getSelfUrl(),
                p.lastIncludedIndex(), p.lastIncludedTerm(), p.data());
    }

    private synchronized void advanceCommitIndex() {
        int majority = (peers.size() + 1) / 2 + 1;
        for (long n = raftLog.lastIndex(); n > commitIndex; n--) {
            if (raftLog.termAt(n) != currentTerm) {
                break;
            }
            int count = 1;
            for (Peer p : peers) {
                if (matchIndex.getOrDefault(p.url(), 0L) >= n) {
                    count++;
                }
            }
            if (count >= majority) {
                commitIndex = n;
                trace("COMMIT up to idx=%d", n);
                addEvent("COMMIT", currentTerm, props.getNodeId() + " committed up to index " + n);
                applyCommitted();
                break;
            }
        }
    }

    private synchronized void applyCommitted() {
        if (delayedApplyEnabled()) {
            notifyAll();
            return;
        }
        while (processed < commitIndex) {
            long index = processed + 1;
            applyCommittedEntry(index, raftLog.get(index));
        }
        maybeSnapshot();
        notifyAll();
    }

    private void delayedApplyLoop() {
        while (true) {
            long index;
            LogEntry entry;
            synchronized (this) {
                while (!shutdownRequested && (paused || processed >= commitIndex)) {
                    try {
                        wait();
                    } catch (InterruptedException e) {
                        if (shutdownRequested) {
                            return;
                        }
                    }
                }
                if (shutdownRequested) {
                    return;
                }
                index = processed + 1;
                entry = raftLog.get(index);
            }

            try {
                Thread.sleep(props.getApplyDelayMs());
            } catch (InterruptedException e) {
                if (shutdownRequested) {
                    return;
                }
                continue;
            }

            synchronized (this) {
                if (shutdownRequested) {
                    return;
                }
                if (paused || processed + 1 != index || index > commitIndex) {
                    continue;
                }
                applyCommittedEntry(index, entry);
                maybeSnapshot();
                notifyAll();
            }
        }
    }

    private void applyCommittedEntry(long index, LogEntry entry) {
        processed = index;
        if (executesState()) {
            long cpuStart = currentThreadCpuTime();
            stateMachine.apply(index, entry.type(), entry.key(), entry.value());
            recordCpu(applyCpuNanos, cpuStart);
            lastApplied = index;
            trace("APPLY idx=%d %s", index, describe(entry));
        } else {
            trace("SKIP-APPLY idx=%d %s (log-only replica)", index, describe(entry));
        }
        Waiter waiter = waiters.remove(index);
        if (waiter != null) {
            waiter.future().complete(waiter.term() == entry.term());
        }
    }

    private synchronized void maybeSnapshot() {
        int threshold = props.getSnapshotThreshold();
        if (threshold <= 0 || !executesState()) {
            return;
        }
        if (lastApplied - raftLog.snapshotIndex() < threshold) {
            return;
        }
        long index = lastApplied;
        long term = raftLog.termAt(index);
        Map<String, String> data = stateMachine.dump(Integer.MAX_VALUE);
        snapshotStore.write(index, term, data);
        raftLog.compactTo(index, term);
        cache = new Cached(index, term, data);
        snapshotsCreated++;
        trace("SNAPSHOT created idx=%d term=%d keys=%d", index, term, data.size());
        trace("LOG TRUNCATED up to idx=%d, %d entries left", raftLog.snapshotIndex(),
                raftLog.lastIndex() - raftLog.snapshotIndex());
        addEvent("SNAPSHOT", term, props.getNodeId() + " created snapshot at index " + index);
    }

    private synchronized void installSnapshotLocal(long index, long term, Map<String, String> data) {
        if (index <= raftLog.snapshotIndex()) {
            return;
        }
        snapshotStore.write(index, term, data);
        boolean restored = false;
        if (executesState() && index > lastApplied) {
            stateMachine.restore(index, data);
            lastApplied = index;
            restored = true;
        }
        raftLog.installSnapshot(index, term);
        if (commitIndex < index) {
            commitIndex = index;
        }
        if (processed < index) {
            processed = index;
        }
        cache = null;
        notifyAll();
        snapshotsInstalled++;
        trace("SNAPSHOT installed idx=%d term=%d keys=%d %s", index, term, data.size(),
                restored ? "(state restored)" : executesState() ? "(state already ahead)" : "(stored only, log-only replica)");
        trace("LOG TRUNCATED up to idx=%d, %d entries left", raftLog.snapshotIndex(),
                raftLog.lastIndex() - raftLog.snapshotIndex());
        addEvent("SNAPSHOT", term, props.getNodeId() + " installed snapshot at index " + index);
    }

    private void maybeFetchSnapshot(long leaderSnapshotIndex) {
        int threshold = props.getSnapshotThreshold();
        if (threshold <= 0 || executesState() || snapshotFetching || leaderUrl == null) {
            return;
        }
        if (leaderSnapshotIndex <= raftLog.snapshotIndex()) {
            return;
        }
        if (commitIndex - raftLog.snapshotIndex() < threshold) {
            return;
        }
        snapshotFetching = true;
        String url = leaderUrl;
        Thread.startVirtualThread(() -> fetchSnapshot(url));
    }

    private void fetchSnapshot(String leader) {
        long cpuStart = currentThreadCpuTime();
        try {
            SnapshotPayload p = snapshotClient.get()
                    .uri(leader + "/raft/snapshot")
                    .retrieve()
                    .body(SnapshotPayload.class);
            if (p != null && p.data() != null) {
                raftPayloadBytesReceived.add(payloadSize(p));
                synchronized (this) {
                    if (!paused) {
                        trace("FETCHED snapshot idx=%d from leader", p.lastIncludedIndex());
                        installSnapshotLocal(p.lastIncludedIndex(), p.lastIncludedTerm(), p.data());
                    }
                }
            }
        } catch (Exception e) {
            LOG.debug("snapshot fetch from {} failed: {}", leader, e.getMessage());
        } finally {
            synchronized (this) {
                snapshotFetching = false;
            }
            recordCpu(raftCpuNanos, cpuStart);
        }
    }

    private synchronized void ensureAlive() {
        if (paused) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "node crashed");
        }
    }

    private boolean candidateLogUpToDate(VoteRequest req) {
        long myLastTerm = raftLog.lastTerm();
        if (req.lastLogTerm() != myLastTerm) {
            return req.lastLogTerm() > myLastTerm;
        }
        return req.lastLogIndex() >= raftLog.lastIndex();
    }

    private void persistMeta() {
        meta.save(currentTerm, votedFor);
    }

    private synchronized void resetElectionTimer() {
        int min = props.getElectionTimeoutMinMs();
        int max = props.getElectionTimeoutMaxMs();
        long timeout = ThreadLocalRandom.current().nextLong(min, max + 1);
        if (!executesState()) {
            timeout += props.getLorElectionDelayMs();
        }
        electionDeadline = System.currentTimeMillis() + timeout;
    }

    private synchronized void stepDown(long term) {
        currentTerm = term;
        votedFor = null;
        role = Role.FOLLOWER;
        leaderId = null;
        leaderUrl = null;
        cache = null;
        persistMeta();
        resetElectionTimer();
        notifyAll();
        LOG.info("{} stepped down to follower in term {}", props.getNodeId(), term);
        addEvent("STEP_DOWN", term, props.getNodeId() + " stepped down to follower");
    }

    private synchronized void becomeLeader() {
        role = Role.LEADER;
        notifyAll();
        leaderId = props.getNodeId();
        leaderUrl = props.getSelfUrl();
        for (Peer p : peers) {
            nextIndex.put(p.url(), raftLog.lastIndex() + 1);
            matchIndex.put(p.url(), 0L);
        }
        LogEntry noop = new LogEntry(currentTerm, "NOOP", null, null);
        raftLog.append(noop);
        noopIndex = raftLog.lastIndex();
        trace("APPEND idx=%d term=%d %s", noopIndex, currentTerm, describe(noop));
        lastHeartbeat = 0;
        LOG.info("{} became LEADER for term {}", props.getNodeId(), currentTerm);
        addEvent("LEADER", currentTerm, props.getNodeId() + " became LEADER");
        advanceCommitIndex();
    }

    private synchronized void addEvent(String type, long term, String message) {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("time", System.currentTimeMillis());
        e.put("node", props.getNodeId());
        e.put("term", term);
        e.put("type", type);
        e.put("message", message);
        events.addFirst(e);
        if (events.size() > 60) {
            events.removeLast();
        }
    }

    private long currentThreadCpuTime() {
        if (!threadMxBean.isCurrentThreadCpuTimeSupported() || !threadMxBean.isThreadCpuTimeEnabled()) {
            return -1;
        }
        return threadMxBean.getCurrentThreadCpuTime();
    }

    private void recordCpu(LongAdder counter, long startedAt) {
        if (startedAt >= 0) {
            long endedAt = currentThreadCpuTime();
            if (endedAt >= startedAt) {
                counter.add(endedAt - startedAt);
            }
        }
    }

    private int payloadSize(Object payload) {
        try {
            return metricsMapper.writeValueAsBytes(payload).length;
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("unable to measure Raft payload size", e);
        }
    }

    private static final class LatencyRecorder {
        private final long[] samples = new long[LATENCY_WINDOW_SIZE];
        private long totalCount;
        private long nextSample;
        private long storedSamples;

        private synchronized void record(long nanos) {
            samples[(int) (nextSample % samples.length)] = nanos;
            nextSample++;
            totalCount++;
            storedSamples = Math.min(storedSamples + 1, samples.length);
        }

        private synchronized void addMetrics(Map<String, Object> metrics, String operation) {
            long[] ordered = new long[(int) storedSamples];
            for (int i = 0; i < storedSamples; i++) {
                ordered[i] = samples[i];
            }
            java.util.Arrays.sort(ordered);
            metrics.put(operation + "LatencyCount", totalCount);
            metrics.put(operation + "LatencyWindowCount", storedSamples);
            metrics.put(operation + "LatencyP50Millis", percentileMillis(ordered, 0.50));
            metrics.put(operation + "LatencyP95Millis", percentileMillis(ordered, 0.95));
            metrics.put(operation + "LatencyP99Millis", percentileMillis(ordered, 0.99));
            metrics.put(operation + "LatencyMaxMillis",
                    ordered.length == 0 ? 0.0 : ordered[ordered.length - 1] / 1_000_000.0);
        }

        private static double percentileMillis(long[] sorted, double percentile) {
            if (sorted.length == 0) {
                return 0.0;
            }
            int index = (int) Math.ceil(percentile * sorted.length) - 1;
            return sorted[Math.max(0, index)] / 1_000_000.0;
        }
    }
}