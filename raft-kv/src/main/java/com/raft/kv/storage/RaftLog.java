package com.raft.kv.storage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.raft.kv.model.LogEntry;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

public class RaftLog {
    private final ObjectMapper mapper = new ObjectMapper();
    private final boolean fsync;
    private final Path file;
    private FileChannel channel;
    private final List<LogEntry> entries = new ArrayList<>();
    private final List<Long> positions = new ArrayList<>();
    private long snapshotIndex = 0;
    private long snapshotTerm = 0;
    private long bytesWritten = 0;

    public RaftLog(Path dir, boolean fsync) {
        this.fsync = fsync;
        try {
            Files.createDirectories(dir);
            this.file = dir.resolve("log.dat");
            byte[] data = Files.exists(file) ? Files.readAllBytes(file) : new byte[0];
            this.channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            parse(data);
            if (data.length == 0) {
                byte[] h = header(0, 0);
                writeFully(ByteBuffer.wrap(h), 0);
                if (fsync) {
                    channel.force(false);
                }
                bytesWritten += h.length;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void parse(byte[] data) throws IOException {
        int start = 0;
        int good = 0;
        boolean first = true;
        for (int i = 0; i < data.length; i++) {
            if (data[i] != '\n') {
                continue;
            }
            String line = new String(data, start, i - start, StandardCharsets.UTF_8);
            try {
                if (first) {
                    JsonNode n = mapper.readTree(line);
                    if (n != null && n.has("base")) {
                        snapshotIndex = n.get("base").asLong();
                        snapshotTerm = n.path("baseTerm").asLong();
                        first = false;
                        good = i + 1;
                        start = i + 1;
                        continue;
                    }
                }
                entries.add(mapper.readValue(line, LogEntry.class));
                positions.add((long) start);
            } catch (IOException e) {
                break;
            }
            first = false;
            good = i + 1;
            start = i + 1;
        }
        if (good < data.length) {
            channel.truncate(good);
            if (fsync) {
                channel.force(false);
            }
        }
    }

    private byte[] header(long base, long term) {
        return ("{\"base\":" + base + ",\"baseTerm\":" + term + "}\n").getBytes(StandardCharsets.UTF_8);
    }

    public synchronized long snapshotIndex() {
        return snapshotIndex;
    }

    public synchronized long snapshotTerm() {
        return snapshotTerm;
    }

    public synchronized long lastIndex() {
        return snapshotIndex + entries.size();
    }

    public synchronized long lastTerm() {
        return entries.isEmpty() ? snapshotTerm : entries.get(entries.size() - 1).term();
    }

    public synchronized long termAt(long index) {
        if (index == snapshotIndex) {
            return snapshotTerm;
        }
        return get(index).term();
    }

    public synchronized LogEntry get(long index) {
        return entries.get((int) (index - snapshotIndex - 1));
    }

    public synchronized List<LogEntry> slice(long from, long to) {
        if (to < from) {
            return new ArrayList<>();
        }
        return new ArrayList<>(entries.subList((int) (from - snapshotIndex - 1), (int) (to - snapshotIndex)));
    }

    public synchronized void append(LogEntry entry) {
        appendAll(List.of(entry));
    }

    public synchronized void appendAll(List<LogEntry> list) {
        if (list.isEmpty()) {
            return;
        }
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            List<Long> newPositions = new ArrayList<>();
            long pos = channel.size();
            for (LogEntry e : list) {
                byte[] bytes = (mapper.writeValueAsString(e) + "\n").getBytes(StandardCharsets.UTF_8);
                newPositions.add(pos + out.size());
                out.writeBytes(bytes);
            }
            byte[] all = out.toByteArray();
            writeFully(ByteBuffer.wrap(all), pos);
            if (fsync) {
                channel.force(false);
            }
            bytesWritten += all.length;
            entries.addAll(list);
            positions.addAll(newPositions);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public synchronized void truncateFrom(long index) {
        int pos = (int) (index - snapshotIndex - 1);
        if (pos < 0 || pos >= entries.size()) {
            return;
        }
        try {
            channel.truncate(positions.get(pos));
            if (fsync) {
                channel.force(false);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        entries.subList(pos, entries.size()).clear();
        positions.subList(pos, positions.size()).clear();
    }

    public synchronized void compactTo(long index, long term) {
        if (index <= snapshotIndex) {
            return;
        }
        int drop = (int) Math.min(index - snapshotIndex, entries.size());
        List<LogEntry> keep = new ArrayList<>(entries.subList(drop, entries.size()));
        rewrite(index, term, keep);
    }

    public synchronized void installSnapshot(long index, long term) {
        if (index <= snapshotIndex) {
            return;
        }
        if (index <= lastIndex() && termAt(index) == term) {
            compactTo(index, term);
        } else {
            rewrite(index, term, new ArrayList<>());
        }
    }

    public synchronized long bytesWritten() {
        return bytesWritten;
    }

    private void rewrite(long index, long term, List<LogEntry> keep) {
        try {
            Path tmp = file.resolveSibling("log.dat.tmp");
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            out.writeBytes(header(index, term));
            List<Long> newPositions = new ArrayList<>();
            for (LogEntry e : keep) {
                newPositions.add((long) out.size());
                out.writeBytes((mapper.writeValueAsString(e) + "\n").getBytes(StandardCharsets.UTF_8));
            }
            byte[] all = out.toByteArray();
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buf = ByteBuffer.wrap(all);
                while (buf.hasRemaining()) {
                    ch.write(buf);
                }
                if (fsync) {
                    ch.force(true);
                }
            }
            channel.close();
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            bytesWritten += all.length;
            entries.clear();
            entries.addAll(keep);
            positions.clear();
            positions.addAll(newPositions);
            snapshotIndex = index;
            snapshotTerm = term;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void writeFully(ByteBuffer buf, long position) throws IOException {
        long p = position;
        while (buf.hasRemaining()) {
            p += channel.write(buf, p);
        }
    }
}