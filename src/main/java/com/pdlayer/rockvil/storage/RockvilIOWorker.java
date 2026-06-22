package com.pdlayer.rockvil.storage;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

public final class RockvilIOWorker extends IOWorker {
    private static final Logger LOGGER = LoggerFactory.getLogger("Rockvil");
    private static final Object UNSAFE = unsafe();
    private static final Method ALLOCATE_INSTANCE = allocateInstanceMethod();
    private static final int MAX_READ_CACHE_ENTRIES = 4096;
    private static final int[][] READ_AHEAD_OFFSETS = {
        {1, 0}, {0, 1}, {-1, 0}, {0, -1}
    };
    private RegionStorageInfo info;
    private RockvilDatabaseRegistry.Lease databaseLease;
    private RockvilDatabase database;
    private WriteOptions writeOptions;
    private Set<CompletableFuture<?>> pendingOperations;
    private Queue<BufferedWrite> writeQueue;
    private AtomicBoolean drainScheduled;
    private ConcurrentHashMap<RecordKey, CompletableFuture<byte[]>> readCache;
    private Queue<RecordKey> readCacheOrder;

    private RockvilIOWorker() {
        super(null, Path.of("."), false);
    }

    public static RockvilIOWorker create(RegionStorageInfo info, Path folder, boolean syncWrites) {
        try {
            RockvilIOWorker worker = (RockvilIOWorker) ALLOCATE_INSTANCE.invoke(UNSAFE, RockvilIOWorker.class);
            worker.init(info, folder, syncWrites);
            return worker;
        } catch (ReflectiveOperationException e) {
            throw new RockvilStorageException("Failed to allocate Rockvil worker", e);
        }
    }

    private void init(RegionStorageInfo info, Path folder, boolean syncWrites) {
        this.info = info;
        this.databaseLease = openDatabase(info, folder);
        this.database = this.databaseLease.database();
        this.writeOptions = new WriteOptions().setSync(syncWrites);
        this.pendingOperations = ConcurrentHashMap.newKeySet();
        this.writeQueue = new ConcurrentLinkedQueue<>();
        this.drainScheduled = new AtomicBoolean();
        this.readCache = new ConcurrentHashMap<>();
        this.readCacheOrder = new ConcurrentLinkedQueue<>();
        LOGGER.info("Using Rockvil storage for {} {} at {}", info.dimension().identifier(), info.type(), databasePath(folder));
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
        CompletableFuture<Void> operation = CompletableFuture.supplyAsync(() -> {
            try {
                return this.prepareWrite(pos, supplier.get());
            } catch (IOException | RocksDBException e) {
                throw new RockvilStorageException("Failed to store " + this.info.type() + " at " + pos, e);
            }
        }, RockvilExecutors.io()).thenCompose(this::enqueueWrite);
        return this.track(operation);
    }

    @Override
    public CompletableFuture<Optional<CompoundTag>> loadAsync(ChunkPos pos) {
        this.readAhead(pos);
        CompletableFuture<Optional<CompoundTag>> operation = this.readBytes(pos).thenApply(value -> {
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
        this.readAhead(pos);
        CompletableFuture<Void> operation = this.readBytes(pos).thenAccept(value -> {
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
        CompletableFuture<Void> pending = this.awaitPendingOperations();
        if (!flush) {
            return pending;
        }
        return pending.thenRunAsync(() -> {
            try (FlushOptions options = new FlushOptions().setWaitForFlush(true)) {
                this.database.db().flush(options, this.database.columnFamilies().records);
            } catch (RocksDBException e) {
                throw new RockvilStorageException("Failed to flush Rockvil database", e);
            }
        }, RockvilExecutors.io());
    }

    @Override
    public RegionStorageInfo storageInfo() {
        return this.info;
    }

    @Override
    public void close() throws IOException {
        try {
            this.synchronize(true).join();
        } finally {
            this.writeOptions.close();
            this.databaseLease.close();
        }
    }

    private BufferedWrite prepareWrite(ChunkPos pos, CompoundTag value) throws IOException, RocksDBException {
        CompletableFuture<Void> completion = new CompletableFuture<>();
        byte[] key = this.key(pos);
        this.readCache.remove(new RecordKey(key));
        if (SharedConstants.DEBUG_DONT_SAVE_WORLD) {
            completion.complete(null);
            return new BufferedWrite(key, null, true, completion);
        }
        return new BufferedWrite(key, value == null ? null : RockvilNbtCodec.encode(value), value == null, completion);
    }

    private CompletableFuture<Void> enqueueWrite(BufferedWrite write) {
        if (write.completion.isDone()) {
            return write.completion;
        }
        this.writeQueue.add(write);
        this.scheduleDrain();
        return write.completion;
    }

    private void scheduleDrain() {
        if (this.drainScheduled.compareAndSet(false, true)) {
            CompletableFuture.runAsync(this::drainWrites, RockvilExecutors.io());
        }
    }

    private void drainWrites() {
        List<BufferedWrite> inFlight = new ArrayList<>();
        try {
            while (true) {
                BufferedWrite first = this.writeQueue.poll();
                if (first == null) {
                    return;
                }
                inFlight.clear();
                try (WriteBatch batch = new WriteBatch()) {
                    batchWrite(batch, first, inFlight);
                    BufferedWrite write;
                    while ((write = this.writeQueue.poll()) != null) {
                        batchWrite(batch, write, inFlight);
                    }
                    this.database.db().write(this.writeOptions, batch);
                }
                for (BufferedWrite write : inFlight) {
                    write.completion.complete(null);
                }
                inFlight.clear();
            }
        } catch (RocksDBException e) {
            RockvilStorageException failure = new RockvilStorageException("Failed to drain Rockvil write buffer", e);
            for (BufferedWrite write : inFlight) {
                write.completion.completeExceptionally(failure);
            }
            BufferedWrite write;
            while ((write = this.writeQueue.poll()) != null) {
                write.completion.completeExceptionally(failure);
            }
            throw failure;
        } finally {
            this.drainScheduled.set(false);
            if (!this.writeQueue.isEmpty()) {
                this.scheduleDrain();
            }
        }
    }

    private void batchWrite(WriteBatch batch, BufferedWrite write, List<BufferedWrite> writes) throws RocksDBException {
        if (write.delete) {
            batch.delete(this.database.columnFamilies().records, write.key);
        } else {
            batch.put(this.database.columnFamilies().records, write.key, write.value);
        }
        writes.add(write);
    }

    private CompletableFuture<byte[]> readBytes(ChunkPos pos) {
        RecordKey key = new RecordKey(this.key(pos));
        CompletableFuture<byte[]> cached = this.readCache.get(key);
        if (cached != null) {
            return cached;
        }
        CompletableFuture<byte[]> read = CompletableFuture.supplyAsync(() -> {
            try {
                return this.database.getRecord(key.bytes);
            } catch (RocksDBException e) {
                throw new RockvilStorageException("Failed to read " + this.info.type() + " at " + pos, e);
            }
        }, RockvilExecutors.io());
        CompletableFuture<byte[]> previous = this.readCache.putIfAbsent(key, read);
        if (previous != null) {
            return previous;
        }
        this.readCacheOrder.add(key);
        this.evictReadCache();
        read.whenComplete((value, throwable) -> {
            if (throwable != null) {
                this.readCache.remove(key, read);
            }
        });
        return read;
    }

    private void readAhead(ChunkPos pos) {
        for (int[] offset : READ_AHEAD_OFFSETS) {
            this.readBytes(new ChunkPos(pos.x() + offset[0], pos.z() + offset[1]));
        }
    }

    private void evictReadCache() {
        while (this.readCache.size() > MAX_READ_CACHE_ENTRIES) {
            RecordKey evicted = this.readCacheOrder.poll();
            if (evicted == null) {
                return;
            }
            this.readCache.remove(evicted);
        }
    }

    private byte[] key(ChunkPos pos) {
        return RockvilRecordKey.binary(this.info, pos);
    }

    private <T> CompletableFuture<T> track(CompletableFuture<T> operation) {
        this.pendingOperations.add(operation);
        operation.whenComplete((ignored, throwable) -> this.pendingOperations.remove(operation));
        return operation;
    }

    private CompletableFuture<Void> awaitPendingOperations() {
        CompletableFuture<?>[] operations = this.pendingOperations.toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(operations);
    }

    private static RockvilDatabaseRegistry.Lease openDatabase(RegionStorageInfo info, Path folder) {
        Path root = dimensionRoot(folder);
        Path databasePath = databasePath(folder);
        try {
            RockvilDatabaseRegistry.Lease lease = RockvilDatabaseRegistry.acquire(databasePath);
            RockvilMcaImporter.importIfNeeded(info, folder, root, lease.database());
            return lease;
        } catch (RocksDBException e) {
            throw new RockvilStorageException("Failed to open Rockvil database at " + databasePath, e);
        }
    }

    private static Path dimensionRoot(Path folder) {
        return folder.getParent() == null ? folder : folder.getParent();
    }

    private static Path databasePath(Path folder) {
        return dimensionRoot(folder).resolve("rockvil");
    }

    private static Object unsafe() {
        try {
            Class<?> unsafeClass = Class.forName("sun.misc.Unsafe");
            Field field = unsafeClass.getDeclaredField("theUnsafe");
            field.setAccessible(true);
            return field.get(null);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static Method allocateInstanceMethod() {
        try {
            Class<?> unsafeClass = Class.forName("sun.misc.Unsafe");
            return unsafeClass.getMethod("allocateInstance", Class.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private record BufferedWrite(byte[] key, byte[] value, boolean delete, CompletableFuture<Void> completion) {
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
