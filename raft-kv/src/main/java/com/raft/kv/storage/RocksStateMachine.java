package com.raft.kv.storage;

import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

public class RocksStateMachine implements StateMachine {
    private static final byte[] PREFIX = "k:".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PREFIX_END = "k;".getBytes(StandardCharsets.UTF_8);
    private static final byte[] APPLIED_KEY = "m:applied".getBytes(StandardCharsets.UTF_8);

    private final Path dir;
    private final Options options;
    private final WriteOptions writeOptions;
    private final RocksDB db;
    private long applied = 0;
    private long written = 0;
    private long count = 0;
    private long nanos = 0;

    public RocksStateMachine(Path dir, boolean sync) {
        this.dir = dir;
        try {
            Files.createDirectories(dir);
            RocksDB.loadLibrary();
            this.options = new Options().setCreateIfMissing(true);
            this.writeOptions = new WriteOptions().setSync(sync);
            this.db = RocksDB.open(options, dir.toString());
            byte[] a = db.get(APPLIED_KEY);
            this.applied = a == null ? 0 : ByteBuffer.wrap(a).getLong();
        } catch (IOException | RocksDBException e) {
            throw new IllegalStateException(e);
        }
    }

    public synchronized void apply(long index, String type, String key, String value) {
        long t0 = System.nanoTime();
        try (WriteBatch batch = new WriteBatch()) {
            long size = 0;
            if ("PUT".equals(type)) {
                byte[] k = prefixed(key);
                byte[] v = value.getBytes(StandardCharsets.UTF_8);
                batch.put(k, v);
                size += k.length + v.length;
            } else if ("DELETE".equals(type)) {
                byte[] k = prefixed(key);
                batch.delete(k);
                size += k.length;
            }
            batch.put(APPLIED_KEY, ByteBuffer.allocate(8).putLong(index).array());
            size += APPLIED_KEY.length + 8;
            db.write(writeOptions, batch);
            written += size;
        } catch (RocksDBException e) {
            throw new IllegalStateException(e);
        }
        applied = index;
        count++;
        nanos += System.nanoTime() - t0;
    }

    public synchronized String get(String key) {
        try {
            byte[] v = db.get(prefixed(key));
            return v == null ? null : new String(v, StandardCharsets.UTF_8);
        } catch (RocksDBException e) {
            throw new IllegalStateException(e);
        }
    }

    public synchronized long lastApplied() { return applied; }

    public synchronized Map<String, String> dump(int limit) {
        Map<String, String> out = new TreeMap<>();
        try (RocksIterator it = db.newIterator()) {
            for (it.seek(PREFIX); it.isValid() && startsWith(it.key(), PREFIX) && out.size() < limit; it.next()) {
                byte[] k = it.key();
                out.put(new String(k, PREFIX.length, k.length - PREFIX.length, StandardCharsets.UTF_8),
                        new String(it.value(), StandardCharsets.UTF_8));
            }
        }
        return out;
    }

    public synchronized long keyCount() {
        try {
            return Math.max(0, db.getLongProperty("rocksdb.estimate-num-keys") - 1);
        } catch (RocksDBException e) {
            return -1;
        }
    }

    public synchronized long bytesWritten() { return written; }

    public synchronized long applyNanos() { return nanos; }

    public synchronized long applyCount() { return count; }

    public long sizeOnDisk() {
        try (Stream<Path> s = Files.walk(dir)) {
            return s.filter(Files::isRegularFile).mapToLong(p -> {
                try {
                    return Files.size(p);
                } catch (IOException e) {
                    return 0L;
                }
            }).sum();
        } catch (IOException e) {
            return 0;
        }
    }

    public synchronized void close() {
        writeOptions.close();
        db.close();
        options.close();
    }

    private static byte[] prefixed(String key) {
        byte[] k = key.getBytes(StandardCharsets.UTF_8);
        byte[] out = new byte[PREFIX.length + k.length];
        System.arraycopy(PREFIX, 0, out, 0, PREFIX.length);
        System.arraycopy(k, 0, out, PREFIX.length, k.length);
        return out;
    }

    private static boolean startsWith(byte[] a, byte[] p) {
        if (a.length < p.length) {
            return false;
        }
        for (int i = 0; i < p.length; i++) {
            if (a[i] != p[i]) {
                return false;
            }
        }
        return true;
    }

    public synchronized void restore(long index, Map<String, String> data) {
        try (WriteBatch batch = new WriteBatch()) {
            batch.deleteRange(PREFIX, PREFIX_END);
            long size = 0;
            for (Map.Entry<String, String> e : data.entrySet()) {
                byte[] k = prefixed(e.getKey());
                byte[] v = e.getValue().getBytes(StandardCharsets.UTF_8);
                batch.put(k, v);
                size += k.length + v.length;
            }
            batch.put(APPLIED_KEY, ByteBuffer.allocate(8).putLong(index).array());
            db.write(writeOptions, batch);
            written += size;
            applied = index;
        } catch (RocksDBException e) {
            throw new IllegalStateException(e);
        }
    }
}