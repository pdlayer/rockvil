package com.pdlayer.rockvil.storage;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.storage.RegionFileVersion;
import net.minecraft.world.level.chunk.storage.RegionStorageInfo;
import org.rocksdb.FlushOptions;
import org.rocksdb.RocksDBException;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One-time import of vanilla Anvil (.mca) data into Rockvil.
 *
 * <p>Each region is written as one RocksDB batch without WAL. The records column family is flushed
 * before the import marker is written with a synced write, so a crash before the marker simply
 * restarts the import from scratch, and a marker on disk always means the data is on disk too.
 *
 * <p>Damaged chunks and regions are skipped with a warning instead of aborting world load, which
 * matches what vanilla does when it meets a corrupt chunk.
 */
final class RockvilMcaImporter {
    private static final Logger LOGGER = LoggerFactory.getLogger("Rockvil");
    private static final Pattern REGION_FILE = Pattern.compile("r\\.(-?\\d+)\\.(-?\\d+)\\.mca");
    private static final int SECTOR_BYTES = 4096;
    private static final int HEADER_BYTES = SECTOR_BYTES * 2;
    private static final int CHUNK_HEADER_BYTES = 5;
    private static final int EXTERNAL_STREAM_FLAG = 0x80;
    private static final int PROGRESS_EVERY_REGIONS = 64;

    private RockvilMcaImporter() {
    }

    static void importIfNeeded(RegionStorageInfo info, Path sourceFolder, Path dimensionRoot, RockvilDatabase database) {
        String importedKey = "rockvil:imported:" + info.type();
        if (isImported(database, importedKey)) {
            RockvilManifest.ensure(dimensionRoot, info);
            return;
        }
        if (!Files.isDirectory(sourceFolder)) {
            RockvilManifest.ensure(dimensionRoot, info);
            markImported(database, importedKey);
            return;
        }

        Stats stats = importFolder(info, sourceFolder, database);
        flushRecords(database);
        RockvilManifest.ensure(dimensionRoot, info);
        markImported(database, importedKey);
        if (stats.skippedChunks > 0 || stats.skippedRegions > 0) {
            LOGGER.warn(
                "Imported {} legacy MCA {} records into Rockvil for {}; skipped {} damaged chunks and {} unreadable region files",
                stats.importedChunks, info.type(), info.dimension().identifier(), stats.skippedChunks, stats.skippedRegions
            );
        } else {
            LOGGER.info("Imported {} legacy MCA {} records into Rockvil for {}", stats.importedChunks, info.type(), info.dimension().identifier());
        }
    }

    private static boolean isImported(RockvilDatabase database, String importedKey) {
        try {
            return database.hasMetadata(importedKey);
        } catch (RocksDBException e) {
            throw new RockvilStorageException("Failed to read Rockvil import marker " + importedKey, e);
        }
    }

    private static void markImported(RockvilDatabase database, String importedKey) {
        try (WriteOptions options = new WriteOptions().setSync(true)) {
            database.db().put(database.columnFamilies().metadata, options, RockvilDatabase.bytes(importedKey), RockvilDatabase.bytes("true"));
        } catch (RocksDBException e) {
            throw new RockvilStorageException("Failed to write Rockvil import marker " + importedKey, e);
        }
    }

    private static void flushRecords(RockvilDatabase database) {
        try (FlushOptions options = new FlushOptions().setWaitForFlush(true)) {
            database.db().flush(options, database.columnFamilies().records);
        } catch (RocksDBException e) {
            throw new RockvilStorageException("Failed to flush imported MCA records", e);
        }
    }

    private static Stats importFolder(RegionStorageInfo info, Path sourceFolder, RockvilDatabase database) {
        Stats stats = new Stats();
        List<Path> regions;
        try (Stream<Path> files = Files.list(sourceFolder)) {
            regions = files
                .filter(file -> REGION_FILE.matcher(file.getFileName().toString()).matches())
                .sorted(Comparator.comparing(file -> file.getFileName().toString()))
                .toList();
        } catch (IOException e) {
            throw new RockvilStorageException("Failed to list legacy MCA " + info.type() + " data in " + sourceFolder, e);
        }
        if (regions.isEmpty()) {
            return stats;
        }

        LOGGER.info("Importing {} legacy MCA {} region files into Rockvil for {}", regions.size(), info.type(), info.dimension().identifier());
        try (WriteOptions writeOptions = new WriteOptions().setDisableWAL(true)) {
            int done = 0;
            for (Path file : regions) {
                Matcher matcher = REGION_FILE.matcher(file.getFileName().toString());
                matcher.matches();
                importRegion(info, file, database, writeOptions, Integer.parseInt(matcher.group(1)), Integer.parseInt(matcher.group(2)), stats);
                done++;
                if (done % PROGRESS_EVERY_REGIONS == 0 && done < regions.size()) {
                    LOGGER.info("Rockvil MCA import {} {}: {}/{} regions", info.dimension().identifier(), info.type(), done, regions.size());
                }
            }
        } catch (RocksDBException e) {
            throw new RockvilStorageException("Failed to import legacy MCA " + info.type() + " data from " + sourceFolder, e);
        }
        return stats;
    }

    private static void importRegion(
        RegionStorageInfo info,
        Path file,
        RockvilDatabase database,
        WriteOptions writeOptions,
        int regionX,
        int regionZ,
        Stats stats
    ) throws RocksDBException {
        int[] locations = new int[SECTOR_BYTES / Integer.BYTES];
        try (RandomAccessFile region = new RandomAccessFile(file.toFile(), "r");
             WriteBatch batch = new WriteBatch()) {
            long fileLength = region.length();
            if (fileLength == 0) {
                return;
            }
            if (fileLength < HEADER_BYTES) {
                LOGGER.warn("Skipping truncated MCA region {} ({} bytes)", file, fileLength);
                stats.skippedRegions++;
                return;
            }
            region.seek(0);
            for (int i = 0; i < locations.length; i++) {
                locations[i] = region.readInt();
            }

            int imported = 0;
            for (int localZ = 0; localZ < 32; localZ++) {
                for (int localX = 0; localX < 32; localX++) {
                    int location = locations[localX + localZ * 32];
                    if (location == 0) {
                        continue;
                    }
                    ChunkPos pos = new ChunkPos((regionX << 5) + localX, (regionZ << 5) + localZ);
                    try {
                        CompoundTag tag = readChunk(region, fileLength, file.getParent(), location, pos);
                        if (tag != null) {
                            batch.put(database.columnFamilies().records, RockvilRecordKey.binary(info, pos), RockvilNbtCodec.encode(tag));
                            imported++;
                        }
                    } catch (IOException | RuntimeException e) {
                        LOGGER.warn("Skipping damaged MCA {} chunk {} in {}: {}", info.type(), pos, file.getFileName(), e.toString());
                        stats.skippedChunks++;
                    }
                }
            }
            if (imported > 0) {
                database.db().write(writeOptions, batch);
                stats.importedChunks += imported;
            }
        } catch (IOException e) {
            LOGGER.warn("Skipping unreadable MCA region {}: {}", file, e.toString());
            stats.skippedRegions++;
        }
    }

    private static CompoundTag readChunk(RandomAccessFile region, long fileLength, Path folder, int location, ChunkPos pos) throws IOException {
        int sectorOffset = location >>> 8;
        int sectorCount = location & 0xFF;
        if (sectorOffset < 2 || sectorCount == 0) {
            throw new IOException("invalid sector location " + sectorOffset + "+" + sectorCount);
        }

        long offset = (long) sectorOffset * SECTOR_BYTES;
        if (offset + CHUNK_HEADER_BYTES > fileLength) {
            throw new IOException("chunk points outside the file");
        }

        region.seek(offset);
        int length = region.readInt();
        if (length == 0) {
            return null;
        }
        if (length < 1 || (long) length + Integer.BYTES > (long) sectorCount * SECTOR_BYTES) {
            throw new IOException("invalid chunk length " + length + " for " + sectorCount + " sectors");
        }
        if (offset + Integer.BYTES + length > fileLength) {
            throw new IOException("chunk is truncated");
        }
        int versionByte = region.readUnsignedByte();

        InputStream raw;
        if ((versionByte & EXTERNAL_STREAM_FLAG) != 0) {
            Path external = folder.resolve("c." + pos.x() + "." + pos.z() + ".mcc");
            if (!Files.isRegularFile(external)) {
                throw new IOException("external chunk file " + external.getFileName() + " is missing");
            }
            raw = new BufferedInputStream(Files.newInputStream(external));
        } else {
            byte[] payload = new byte[length - 1];
            region.readFully(payload);
            raw = new ByteArrayInputStream(payload);
        }

        int versionId = versionByte & ~EXTERNAL_STREAM_FLAG;
        RegionFileVersion version = RegionFileVersion.fromId(versionId);
        if (version == null || version == RegionFileVersion.VERSION_CUSTOM) {
            raw.close();
            throw new IOException("unsupported compression id " + versionId);
        }
        try (DataInputStream data = new DataInputStream(version.wrap(raw))) {
            return NbtIo.read(data, NbtAccounter.unlimitedHeap());
        }
    }

    private static final class Stats {
        int importedChunks;
        int skippedChunks;
        int skippedRegions;
    }
}
