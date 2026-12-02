package com.raft.kv.storage;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.nio.file.StandardCopyOption;

public class FileStateMachine implements StateMachine {
    public record Rec(long i, String t, String k, String v) {}

    private final ObjectMapper mapper = new ObjectMapper();
    private final boolean sync;
    private final Path file;
    private  FileChannel channel;
    private final Map<String, String> map = new HashMap<>();
    private long applied = 0;
    private long written = 0;
    private long count = 0;
    private long nanos = 0;

    public FileStateMachine(Path dir, boolean sync) {
        this.sync = sync;
        try {
            Files.createDirectories(dir);
            this.file = dir.resolve("state.dat");
            if (Files.exists(file)) {
                replay();
            }
            this.channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void replay() throws IOException {
        byte[] data = Files.readAllBytes(file);
        int start = 0;
        int good = 0;
        for (int i = 0; i < data.length; i++) {
            if (data[i] == '\n') {
                String line = new String(data, start, i - start, StandardCharsets.UTF_8);
                try {
                    Rec r = mapper.readValue(line, Rec.class);
                    if ("PUT".equals(r.t())) {
                        map.put(r.k(), r.v());
                    } else if ("DELETE".equals(r.t())) {
                        map.remove(r.k());
                    }
                    applied = r.i();
                    good = i + 1;
                } catch (IOException e) {
                    break;
                }
                start = i + 1;
            }
        }
        if (good < data.length) {
            try (FileChannel ch = FileChannel.open(file, StandardOpenOption.WRITE)) {
                ch.truncate(good);
            }
        }
    }

    public synchronized void apply(long index, String type, String key, String value) {
        long t0 = System.nanoTime();
        try {
            byte[] bytes = (mapper.writeValueAsString(new Rec(index, type, key, value)) + "\n").getBytes(StandardCharsets.UTF_8);
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
            if (sync) {
                channel.force(false);
            }
            written += bytes.length;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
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

    public synchronized long keyCount() { return map.size(); }

    public synchronized long bytesWritten() { return written; }

    public synchronized long applyNanos() { return nanos; }

    public synchronized long applyCount() { return count; }

    public long sizeOnDisk() {
        try {
            return Files.size(file);
        } catch (IOException e) {
            return 0;
        }
    }

    public synchronized void close() {
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public synchronized void restore(long index, Map<String, String> data) {
        try {
            channel.close();
            Path tmp = file.resolveSibling("state.dat.tmp");
            long total = 0;
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                if (data.isEmpty()) {
                    byte[] b = (mapper.writeValueAsString(new Rec(index, "NOOP", null, null)) + "\n").getBytes(StandardCharsets.UTF_8);
                    ByteBuffer buf = ByteBuffer.wrap(b);
                    while (buf.hasRemaining()) {
                        ch.write(buf);
                    }
                    total += b.length;
                }
                for (Map.Entry<String, String> e : data.entrySet()) {
                    byte[] b = (mapper.writeValueAsString(new Rec(index, "PUT", e.getKey(), e.getValue())) + "\n").getBytes(StandardCharsets.UTF_8);
                    ByteBuffer buf = ByteBuffer.wrap(b);
                    while (buf.hasRemaining()) {
                        ch.write(buf);
                    }
                    total += b.length;
                }
                ch.force(true);
            }
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            written += total;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        map.clear();
        map.putAll(data);
        applied = index;
    }
}