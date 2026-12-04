package com.pdlayer.rockvil.storage;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;
import net.minecraft.SharedConstants;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.StreamTagVisitor;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.storage.IOWorker;
import net.minecraft.world.level.chunk.storage.RegionStorageInfo;
import org.rocksdb.FlushOptions;
import org.rocksdb.RocksDBException;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * RocksDB-backed replacement for the vanilla {@link IOWorker}.
 *
 * <p>The vanilla constructor is still run: it only allocates in-memory state (a lazily opened
 * {@code RegionFileStorage} and an idle executor) and never touches region files, because every
 * public method of {@link IOWorker} is overridden here.
 *
 * <p>Consistency rules:
 * <ul>
 *   <li>Every {@code store} registers itself as the newest pending write for its chunk before any
 *   asynchronous work starts. Encoding runs in parallel, but only the newest pending write for a
 *   key is ever written; an older write that is superseded completes together with the newer one.
 *   Writes for one chunk therefore land in call order.</li>
 *   <li>Reads see pending writes first, so a chunk that was just saved is never reloaded from the
 *   older RocksDB value.</li>
 *   <li>The read cache only holds values read from RocksDB. A store invalidates the key, and a
 *   cache entry is only kept if no write for that key was pending when its read was started.</li>
 *   <li>Every public operation is admitted under the read side of {@link #lifecycle} and registered
 *   in {@link #pendingOperations} before the lock is released. {@link #close()} flips
 *   {@link #closed} under the write side, so after that point no new operation can start, and every
 *   admitted one is already visible to the wait loop before RocksDB is released.</li>
 * </ul>
 */
public final class RockvilIOWorker extends IOWorker {
    private static final Logger LOGGER = LoggerFactory.getLogger("Rockvil");
    private static final int MAX_READ_CACHE_ENTRIES = 4096;
    private static final int[][] READ_AHEAD_OFFSETS = {
        {1, 0}, {0, 1}, {-1, 0}, {0, -1}
    };

    private final RegionStorageInfo info;
    private final RockvilDatabaseRegistry.Lease databaseLease;
    private final RockvilDatabase database;
    private final WriteOptions writeOptions;
    private final Set<CompletableFuture<?>> pendingOperations = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<RecordKey, PendingWrite> pendingWrites = new ConcurrentHashMap<>();
    private final Queue<PendingWrite> writeQueue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean drainScheduled = new AtomicBoolean();
    private final ConcurrentHashMap<RecordKey, CompletableFuture<byte[]>> readCache = new ConcurrentHashMap<>();
    private final Queue<RecordKey> readCacheOrder = new ConcurrentLinkedQueue<>();
    private final AtomicInteger readCacheOrderSize = new AtomicInteger();
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private final CompletableFuture<Void> closeCompletion = new CompletableFuture<>();
    private volatile boolean closed;

    private RockvilIOWorker(RegionStorageInfo info, Path folder, boolean syncWrites) {
        super(info, folder, syncWrites);
        this.info = info;
        this.databaseLease = openDatabase(info, folder);
        this.database = this.databaseLease.database();
        this.writeOptions = new WriteOptions().setSync(syncWrites);
        LOGGER.info("Using Rockvil storage for {} {} at {}", info.dimension().identifier(), info.type(), databasePath(folder));
    }

    public static RockvilIOWorker create(RegionStorageInfo info, Path folder, boolean syncWrites) {
        return new RockvilIOWorker(info, folder, syncWrites);
    }

    @Override
    public boolean isOldChunkAround(ChunkPos pos, int range) {
        return false;
    }

    @Override
    public CompletableFuture<Void> store(ChunkPos pos, CompoundTag value) {
        return this.store(pos, () -> value);
    }

    @Override
    public CompletableFuture<Void> store(ChunkPos pos, Supplier<CompoundTag> supplier) {
        return this.admit(() -> this.storeAdmitted(pos, supplier));
    }

    private CompletableFuture<Void> storeAdmitted(ChunkPos pos, Supplier<CompoundTag> supplier) {
        RecordKey key = this.key(pos);
        PendingWrite write = new PendingWrite(key);
        this.pendingWrites.compute(key, (ignored, previous) -> {
            if (previous != null) {
                // The previous write may now be skipped; whoever waits for it is released together
                // with this one. Kept as a flat list so long supersede chains never recurse.
                write.superseded = new Superseded(previous.completion, previous.superseded);
            }
            return write;
        });
        this.readCache.remove(key);
        this.track(write.completion);
        CompletableFuture.runAsync(() -> this.encode(pos, write, supplier), RockvilExecutors.io());
        return write.completion;
    }

    @Override
    public CompletableFuture<Optional<CompoundTag>> loadAsync(ChunkPos pos) {
        return this.admit(() -> this.loadAdmitted(pos));
    }

    private CompletableFuture<Optional<CompoundTag>> loadAdmitted(ChunkPos pos) {
        RecordKey key = this.key(pos);
        this.readAhead(pos);
        CompletableFuture<byte[]> read = this.readBytes(key);
        // The chunk is about to live in memory; keeping its serialized copy would only cost heap.
        this.readCache.remove(key, read);
        CompletableFuture<Optional<CompoundTag>> operation = read.thenApply(value -> {
            try {
                return value == null ? Optional.empty() : Optional.of(RockvilNbtCodec.decode(value));
            } catch (IOException e) {
                throw new RockvilStorageException("Failed to load " + this.info.type() + " at " + pos, e);
            }
        });
        return this.track(operation);
    }

    @Override
    public CompletableFuture<Void> scanChunk(ChunkPos pos, StreamTagVisitor visitor) {
        return this.admit(() -> this.scanAdmitted(pos, visitor));
    }

    private CompletableFuture<Void> scanAdmitted(ChunkPos pos, StreamTagVisitor visitor) {
        this.readAhead(pos);
        CompletableFuture<Void> operation = this.readBytes(this.key(pos)).thenAccept(value -> {
            try {
                if (value != null) {
                    RockvilNbtCodec.parse(value, visitor);
                }
            } catch (IOException e) {
                throw new RockvilStorageException("Failed to scan " + this.info.type() + " at " + pos, e);
            }
        });
        return this.track(operation);
    }

    @Override
    public CompletableFuture<Void> synchronize(boolean flush) {
        Lock lock = this.lifecycle.readLock();
        lock.lock();
        try {
            if (this.closed) {
                // close() waits for everything and flushes; that is exactly what was asked for.
                return this.closeCompletion;
            }
            CompletableFuture<Void> pending = this.awaitPendingOperations();
            if (!flush) {
                return pending;
            }
            // Tracked so close() cannot release RocksDB while this flush is still queued.
            return this.track(pending.thenRunAsync(this::flush, RockvilExecutors.io()));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public RegionStorageInfo storageInfo() {
        return this.info;
    }

    @Override
    public void close() throws IOException {
        Lock lock = this.lifecycle.writeLock();
        lock.lock();
        boolean alreadyClosing;
        try {
            alreadyClosing = this.closed;
            this.closed = true;
        } finally {
            lock.unlock();
        }
        if (alreadyClosing) {
            // Another thread is closing; return (or fail) once it is done, like a normal close would.
            try {
                this.closeCompletion.join();
            } catch (CompletionException e) {
                throw rethrow(unwrap(e));
            }
            return;
        }

        Throwable failure = null;
        try {
            // No operation can be admitted any more, and every admitted one is already tracked.
            // Wait for all of them (including read-ahead and queued flushes) so nothing touches
            // RocksDB after the lease is released.
            while (!this.pendingOperations.isEmpty()) {
                this.awaitPendingOperations().join();
            }
            this.flush();
        } catch (Throwable e) {
            failure = e;
        }
        // Each step runs even if an earlier one failed, and closeCompletion is always completed,
        // so a second close() or synchronize() can never wait forever.
        try {
            this.writeOptions.close();
        } catch (Throwable e) {
            failure = merge(failure, e);
        }
        try {
            this.databaseLease.close();
        } catch (Throwable e) {
            failure = merge(failure, e);
        }
        if (failure == null) {
            this.closeCompletion.complete(null);
            return;
        }
        this.closeCompletion.completeExceptionally(failure);
        throw rethrow(failure);
    }

    private static Throwable merge(Throwable first, Throwable next) {
        if (first == null) {
            return next;
        }
        if (first != next) {
            first.addSuppressed(next);
        }
        return first;
    }

    private static IOException rethrow(Throwable failure) {
        if (failure instanceof IOException io) {
            return io;
        }
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        return new IOException("Failed to close Rockvil worker", failure);
    }

    private <T> CompletableFuture<T> admit(Supplier<CompletableFuture<T>> operation) {
        Lock lock = this.lifecycle.readLock();
        lock.lock();
        try {
            if (this.closed) {
                return CompletableFuture.failedFuture(this.closedException());
            }
            return operation.get();
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        } finally {
            lock.unlock();
        }
    }

    private void encode(ChunkPos pos, PendingWrite write, Supplier<CompoundTag> supplier) {
        byte[] value;
        try {
            CompoundTag tag = supplier.get();
            value = tag == null ? null : RockvilNbtCodec.encode(tag);
        } catch (Throwable e) {
            RockvilStorageException failure = new RockvilStorageException("Failed to store " + this.info.type() + " at " + pos, e);
            write.encoded.completeExceptionally(failure);
            this.finish(write, failure);
            return;
        }
        write.encoded.complete(value);
        if (SharedConstants.DEBUG_DONT_SAVE_WORLD) {
            this.finish(write, null);
            return;
        }
        this.writeQueue.add(write);
        this.scheduleDrain();
    }

    private void scheduleDrain() {
        if (this.drainScheduled.compareAndSet(false, true)) {
            CompletableFuture.runAsync(this::drainWrites, RockvilExecutors.io());
        }
    }

    private void drainWrites() {
        List<PendingWrite> inFlight = new ArrayList<>();
        try {
            PendingWrite write;
            while ((write = this.writeQueue.poll()) != null) {
                inFlight.clear();
                try (WriteBatch batch = new WriteBatch()) {
                    do {
                        this.batchWrite(batch, write, inFlight);
                    } while ((write = this.writeQueue.poll()) != null);
                    if (!inFlight.isEmpty()) {
                        this.database.db().write(this.writeOptions, batch);
                    }
                }
                for (PendingWrite done : inFlight) {
                    this.finish(done, null);
                }
                inFlight.clear();
            }
        } catch (RocksDBException | RuntimeException e) {
            RockvilStorageException failure = new RockvilStorageException("Failed to write Rockvil " + this.info.type() + " records", e);
            LOGGER.error("Rockvil write batch failed", failure);
            for (PendingWrite failed : inFlight) {
                this.finish(failed, failure);
            }
            PendingWrite failed;
            while ((failed = this.writeQueue.poll()) != null) {
                this.finish(failed, failure);
            }
        } finally {
            this.drainScheduled.set(false);
            if (!this.writeQueue.isEmpty()) {
                this.scheduleDrain();
            }
        }
    }

    private void batchWrite(WriteBatch batch, PendingWrite write, List<PendingWrite> inFlight) throws RocksDBException {
        if (this.pendingWrites.get(write.key) != write) {
            // Superseded by a newer store for the same chunk; that one completes this future.
            return;
        }
        byte[] value = write.encoded.join();
        if (value == null) {
            batch.delete(this.database.columnFamilies().records, write.key.bytes);
        } else {
            batch.put(this.database.columnFamilies().records, write.key.bytes, value);
        }
        inFlight.add(write);
    }

    private void finish(PendingWrite write, Throwable failure) {
        // Only drop the pending entry once RocksDB has the value, so readers never fall back to
        // an older record in between.
        this.pendingWrites.remove(write.key, write);
        complete(write.completion, failure);
        for (Superseded node = write.superseded; node != null; node = node.next) {
            complete(node.completion, failure);
        }
    }

    private static void complete(CompletableFuture<Void> future, Throwable failure) {
        if (failure == null) {
            future.complete(null);
        } else {
            future.completeExceptionally(failure);
        }
    }

    private CompletableFuture<byte[]> readBytes(RecordKey key) {
        PendingWrite pending = this.pendingWrites.get(key);
        if (pending != null) {
            // Tracked: if encoding failed this falls back to a RocksDB read.
            return this.track(this.readPending(key, pending));
        }
        CompletableFuture<byte[]> cached = this.readCache.get(key);
        if (cached != null) {
            return cached;
        }

        CompletableFuture<byte[]> read = new CompletableFuture<>();
        CompletableFuture<byte[]> previous = this.readCache.putIfAbsent(key, read);
        if (previous != null) {
            return previous;
        }
        // A store may have registered between the first check and the cache insert. If so, its
        // value wins and this entry must not be cached.
        pending = this.pendingWrites.get(key);
        if (pending != null) {
            this.readCache.remove(key, read);
            forwardValue(this.readPending(key, pending), read);
            return this.track(read);
        }

        this.readCacheOrder.add(key);
        this.readCacheOrderSize.incrementAndGet();
        this.evictReadCache();
        this.track(read);
        CompletableFuture.runAsync(() -> {
            try {
                read.complete(this.database.getRecord(key.bytes));
            } catch (Throwable e) {
                this.readCache.remove(key, read);
                read.completeExceptionally(new RockvilStorageException("Failed to read " + this.info.type() + " record", e));
            }
        }, RockvilExecutors.io());
        return read;
    }

    private CompletableFuture<byte[]> readPending(RecordKey key, PendingWrite pending) {
        // If encoding the pending value failed, nothing was written: fall back to RocksDB.
        return pending.encoded.exceptionallyCompose(ignored -> this.readDirect(key));
    }

    private CompletableFuture<byte[]> readDirect(RecordKey key) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return this.database.getRecord(key.bytes);
            } catch (RocksDBException e) {
                throw new RockvilStorageException("Failed to read " + this.info.type() + " record", e);
            }
        }, RockvilExecutors.io());
    }

    private void readAhead(ChunkPos pos) {
        for (int[] offset : READ_AHEAD_OFFSETS) {
            this.readBytes(this.key(new ChunkPos(pos.x() + offset[0], pos.z() + offset[1])));
        }
    }

    private void evictReadCache() {
        while (this.readCacheOrderSize.get() > MAX_READ_CACHE_ENTRIES) {
            RecordKey evicted = this.readCacheOrder.poll();
            if (evicted == null) {
                return;
            }
            this.readCacheOrderSize.decrementAndGet();
            this.readCache.remove(evicted);
        }
    }

    private void flush() {
        // One waiting flush at a time per database (chunk, entities and POI workers share it).
        // Concurrent waiting flushes of the same column family add nothing and could stall
        // forever in RocksDB behind each other's write-stall checks.
        synchronized (this.database) {
            try (FlushOptions options = new FlushOptions().setWaitForFlush(true).setAllowWriteStall(true)) {
                this.database.db().flush(options, this.database.columnFamilies().records);
            } catch (RocksDBException e) {
                throw new RockvilStorageException("Failed to flush Rockvil database", e);
            }
        }
    }

    private RecordKey key(ChunkPos pos) {
        return new RecordKey(RockvilRecordKey.binary(this.info, pos));
    }

    private <T> CompletableFuture<T> track(CompletableFuture<T> operation) {
        this.pendingOperations.add(operation);
        operation.whenComplete((ignored, throwable) -> this.pendingOperations.remove(operation));
        return operation;
    }

    private CompletableFuture<Void> awaitPendingOperations() {
        // Failures are reported to the callers of the individual operations; waiting must not
        // stop early because one of them failed.
        CompletableFuture<?>[] operations = this.pendingOperations.stream()
            .map(operation -> operation.handle((ignored, throwable) -> null))
            .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(operations);
    }

    private RockvilStorageException closedException() {
        return new RockvilStorageException("Rockvil " + this.info.type() + " worker is closed", null);
    }

    private static void forwardValue(CompletableFuture<byte[]> source, CompletableFuture<byte[]> target) {
        source.whenComplete((value, throwable) -> {
            if (throwable == null) {
                target.complete(value);
            } else {
                target.completeExceptionally(unwrap(throwable));
            }
        });
    }

    private static Throwable unwrap(Throwable throwable) {
        return throwable instanceof CompletionException && throwable.getCause() != null ? throwable.getCause() : throwable;
    }

    private static RockvilDatabaseRegistry.Lease openDatabase(RegionStorageInfo info, Path folder) {
        Path root = dimensionRoot(folder);
        Path databasePath = databasePath(folder);
        RockvilDatabaseRegistry.Lease lease;
        try {
            lease = RockvilDatabaseRegistry.acquire(databasePath);
        } catch (RocksDBException e) {
            throw new RockvilStorageException("Failed to open Rockvil database at " + databasePath, e);
        }
        try {
            RockvilMcaImporter.importIfNeeded(info, folder, root, lease.database());
            return lease;
        } catch (RuntimeException e) {
            lease.close();
            throw e;
        }
    }

    private static Path dimensionRoot(Path folder) {
        return folder.getParent() == null ? folder : folder.getParent();
    }

    private static Path databasePath(Path folder) {
        return dimensionRoot(folder).resolve("rockvil");
    }

    private static final class PendingWrite {
        final RecordKey key;
        /** Encoded NBT, or {@code null} when the record is deleted. */
        final CompletableFuture<byte[]> encoded = new CompletableFuture<>();
        final CompletableFuture<Void> completion = new CompletableFuture<>();
        /** Older writes for the same key that this write replaced; set once, before publication. */
        Superseded superseded;

        PendingWrite(RecordKey key) {
            this.key = key;
        }
    }

    private record Superseded(CompletableFuture<Void> completion, Superseded next) {
    }

    private record RecordKey(byte[] bytes) {
        @Override
        public boolean equals(Object object) {
            return object instanceof RecordKey other && Arrays.equals(this.bytes, other.bytes);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(this.bytes);
        }
    }
}
