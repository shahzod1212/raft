package com.raft.kv.storage;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.TreeMap;

public class SnapshotStore {
    public record Meta(long lastIncludedIndex, long lastIncludedTerm, long keys) {}

    private final ObjectMapper mapper = new ObjectMapper();
    private final boolean fsync;
    private final Path file;
    private final Path tmp;
    private Meta meta = null;
    private long bytesWritten = 0;

    public SnapshotStore(Path dir, boolean fsync) {
        this.fsync = fsync;
        this.file = dir.resolve("snapshot.dat");
        this.tmp = dir.resolve("snapshot.dat.tmp");
        try {
            Files.createDirectories(dir);
            if (Files.exists(file)) {
                try (BufferedReader r = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                    String line = r.readLine();
                    if (line != null) {
                        JsonNode n = mapper.readTree(line);
                        meta = new Meta(n.path("lastIncludedIndex").asLong(), n.path("lastIncludedTerm").asLong(),
                                n.path("keys").asLong());
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public synchronized Meta meta() {
        return meta;
    }

    public synchronized Map<String, String> readData() {
        if (!Files.exists(file)) {
            return new TreeMap<>();
        }
        try (BufferedReader r = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            r.readLine();
            String body = r.readLine();
            if (body == null) {
                return new TreeMap<>();
            }
            return mapper.readValue(body, new TypeReference<TreeMap<String, String>>() {});
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public synchronized void write(long index, long term, Map<String, String> data) {
        try {
            Meta m = new Meta(index, term, data.size());
            byte[] header = (mapper.writeValueAsString(m) + "\n").getBytes(StandardCharsets.UTF_8);
            byte[] body = (mapper.writeValueAsString(data) + "\n").getBytes(StandardCharsets.UTF_8);
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer h = ByteBuffer.wrap(header);
                while (h.hasRemaining()) {
                    ch.write(h);
                }
                ByteBuffer b = ByteBuffer.wrap(body);
                while (b.hasRemaining()) {
                    ch.write(b);
                }
                if (fsync) {
                    ch.force(true);
                }
            }
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            meta = m;
            bytesWritten += header.length + body.length;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public synchronized long bytesWritten() {
        return bytesWritten;
    }

    public synchronized long fileSize() {
        try {
            return Files.exists(file) ? Files.size(file) : 0;
        } catch (IOException e) {
            return 0;
        }
    }
}