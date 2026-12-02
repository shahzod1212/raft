package com.raft.kv.storage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

public class MetaStore {
    private final ObjectMapper mapper = new ObjectMapper();
    private final Path file;
    private final Path tmp;
    private final boolean fsync;
    private long term = 0;
    private String votedFor = null;

    public MetaStore(Path dir, boolean fsync) {
        this.fsync = fsync;
        this.file = dir.resolve("meta.json");
        this.tmp = dir.resolve("meta.json.tmp");
        try {
            Files.createDirectories(dir);
            if (Files.exists(file)) {
                JsonNode node = mapper.readTree(Files.readAllBytes(file));
                term = node.path("term").asLong(0);
                JsonNode vote = node.path("votedFor");
                votedFor = vote.isMissingNode() || vote.isNull() ? null : vote.asText();
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public synchronized long term() {
        return term;
    }

    public synchronized String votedFor() {
        return votedFor;
    }

    public synchronized void save(long newTerm, String newVotedFor) {
        ObjectNode node = mapper.createObjectNode();
        node.put("term", newTerm);
        if (newVotedFor == null) {
            node.putNull("votedFor");
        } else {
            node.put("votedFor", newVotedFor);
        }
        try {
            ByteBuffer buf = ByteBuffer.wrap(mapper.writeValueAsBytes(node));
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                while (buf.hasRemaining()) {
                    ch.write(buf);
                }
                if (fsync) {
                    ch.force(true);
                }
            }
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            term = newTerm;
            votedFor = newVotedFor;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}