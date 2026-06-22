package com.pdlayer.rockvil.storage;

import java.util.concurrent.atomic.AtomicBoolean;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.CompactionStyle;
import org.rocksdb.CompressionType;
import org.rocksdb.DBOptions;
import org.rocksdb.Env;
import org.rocksdb.Priority;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class RockvilRocksTuning {
    private static final Logger LOGGER = LoggerFactory.getLogger("Rockvil");
    private static final AtomicBoolean LOGGED = new AtomicBoolean();
    private static final int CPUS = Math.max(2, Runtime.getRuntime().availableProcessors());
    static final int JAVA_IO_THREADS = intProperty("rockvil.ioThreads", Math.max(4, Math.min(8, CPUS - 2)));
    static final int BACKGROUND_JOBS = intProperty("rockvil.rocks.backgroundJobs", Math.max(4, Math.min(8, CPUS - 2)));
    static final int HIGH_PRIORITY_THREADS = intProperty("rockvil.rocks.flushThreads", Math.max(1, Math.min(2, BACKGROUND_JOBS / 3)));
    static final int LOW_PRIORITY_THREADS = intProperty("rockvil.rocks.compactionThreads", Math.max(2, BACKGROUND_JOBS - HIGH_PRIORITY_THREADS));
    static final int SUBCOMPACTIONS = intProperty("rockvil.rocks.subcompactions", Math.max(2, Math.min(4, LOW_PRIORITY_THREADS)));
    static final long WRITE_BUFFER_SIZE = longProperty("rockvil.rocks.writeBufferBytes", 64L * 1024L * 1024L);
    static final int WRITE_BUFFER_COUNT = intProperty("rockvil.rocks.writeBufferCount", 4);
    static final long BLOCK_CACHE_SIZE = longProperty("rockvil.rocks.blockCacheBytes", 128L * 1024L * 1024L);

    private RockvilRocksTuning() {
    }

    static DBOptions dbOptions(boolean readOnly) {
        Env env = Env.getDefault()
            .setBackgroundThreads(LOW_PRIORITY_THREADS, Priority.LOW)
            .setBackgroundThreads(HIGH_PRIORITY_THREADS, Priority.HIGH)
            .incBackgroundThreadsIfNeeded(LOW_PRIORITY_THREADS, Priority.LOW)
            .incBackgroundThreadsIfNeeded(HIGH_PRIORITY_THREADS, Priority.HIGH);

        return new DBOptions()
            .setCreateIfMissing(!readOnly)
            .setCreateMissingColumnFamilies(!readOnly)
            .setEnv(env)
            .setIncreaseParallelism(BACKGROUND_JOBS)
            .setMaxBackgroundJobs(BACKGROUND_JOBS)
            .setMaxBackgroundCompactions(LOW_PRIORITY_THREADS)
            .setMaxBackgroundFlushes(HIGH_PRIORITY_THREADS)
            .setMaxSubcompactions(SUBCOMPACTIONS)
            .setMaxFileOpeningThreads(Math.max(2, Math.min(8, CPUS)))
            .setCompactionReadaheadSize(2L * 1024L * 1024L)
            .setBytesPerSync(1024L * 1024L)
            .setWalBytesPerSync(1024L * 1024L)
            .setAllowConcurrentMemtableWrite(true)
            .setEnablePipelinedWrite(true)
            .setEnableThreadTracking(true)
            .setStatsDumpPeriodSec(60);
    }

    static ColumnFamilyOptions columnFamilyOptions(BlockBasedTableConfig tableConfig) {
        return new ColumnFamilyOptions()
            .optimizeLevelStyleCompaction(WRITE_BUFFER_SIZE)
            .setTableFormatConfig(tableConfig)
            .setCompactionStyle(CompactionStyle.LEVEL)
            .setCompressionType(CompressionType.ZSTD_COMPRESSION)
            .setBottommostCompressionType(CompressionType.ZSTD_COMPRESSION)
            .setWriteBufferSize(WRITE_BUFFER_SIZE)
            .setMaxWriteBufferNumber(WRITE_BUFFER_COUNT)
            .setMinWriteBufferNumberToMerge(2)
            .setLevel0FileNumCompactionTrigger(4)
            .setLevel0SlowdownWritesTrigger(16)
            .setLevel0StopWritesTrigger(32)
            .setLevelCompactionDynamicLevelBytes(true)
            .setTargetFileSizeBase(64L * 1024L * 1024L)
            .setMaxBytesForLevelBase(256L * 1024L * 1024L)
            .setMaxCompactionBytes(512L * 1024L * 1024L)
            .setReportBgIoStats(true);
    }

    static BlockBasedTableConfig tableConfig() {
        return new BlockBasedTableConfig()
            .setBlockCacheSize(BLOCK_CACHE_SIZE)
            .setCacheNumShardBits(6)
            .setBlockSize(16L * 1024L)
            .setCacheIndexAndFilterBlocks(true)
            .setCacheIndexAndFilterBlocksWithHighPriority(true)
            .setPinL0FilterAndIndexBlocksInCache(true);
    }

    static void log() {
        if (!LOGGED.compareAndSet(false, true)) {
            return;
        }
        LOGGER.info(
            "Rockvil RocksDB tuning: javaIoThreads={}, bgJobs={}, flushThreads={}, compactionThreads={}, subcompactions={}, writeBuffer={}MiB x{}, blockCache={}MiB",
            JAVA_IO_THREADS,
            BACKGROUND_JOBS,
            HIGH_PRIORITY_THREADS,
            LOW_PRIORITY_THREADS,
            SUBCOMPACTIONS,
            WRITE_BUFFER_SIZE / 1024L / 1024L,
            WRITE_BUFFER_COUNT,
            BLOCK_CACHE_SIZE / 1024L / 1024L
        );
    }

    private static int intProperty(String key, int fallback) {
        return Math.max(1, Integer.getInteger(key, fallback));
    }

    private static long longProperty(String key, long fallback) {
        return Math.max(1L, Long.getLong(key, fallback));
    }
}
