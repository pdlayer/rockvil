package com.pdlayer.rockvil.storage;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import java.util.zip.InflaterInputStream;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.storage.RegionStorageInfo;
import org.rocksdb.RocksDBException;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class RockvilMcaImporter {
    private static final Logger LOGGER = LoggerFactory.getLogger("Rockvil");
    private static final Pattern REGION_FILE = Pattern.compile("r\\.(-?\\d+)\\.(-?\\d+)\\.mca");
    private static final int SECTOR_BYTES = 4096;

    private RockvilMcaImporter() {
    }

    static void importIfNeeded(RegionStorageInfo info, Path sourceFolder, Path dimensionRoot, RockvilDatabase database) {
        String importedKey = "rockvil:imported:" + info.type();
        if (!Files.isDirectory(sourceFolder)) {
            RockvilManifest.ensure(dimensionRoot, info);
            markImported(database, importedKey);
            return;
        }

        if (isImported(database, importedKey)) {
            RockvilManifest.ensure(dimensionRoot, info);
            return;
        }
        int imported = importFolder(info, sourceFolder, database);
        RockvilManifest.ensure(dimensionRoot, info);
        markImported(database, importedKey);
        LOGGER.info("Imported {} legacy MCA {} records into Rockvil for {}", imported, info.type(), info.dimension().identifier());
    }

    private static boolean isImported(RockvilDatabase database, String importedKey) {
        try {
            return database.hasMetadata(importedKey);
        } catch (RocksDBException e) {
            throw new RockvilStorageException("Failed to read Rockvil import marker " + importedKey, e);
        }
    }

    private static void markImported(RockvilDatabase database, String importedKey) {
        try {
            database.putMetadata(importedKey, "true");
        } catch (RocksDBException e) {
            throw new RockvilStorageException("Failed to write Rockvil import marker " + importedKey, e);
        }
    }

    private static int importFolder(RegionStorageInfo info, Path sourceFolder, RockvilDatabase database) {
        int imported = 0;
        try (WriteOptions writeOptions = new WriteOptions(); Stream<Path> files = Files.list(sourceFolder)) {
            for (Path file : files.toList()) {
                Matcher matcher = REGION_FILE.matcher(file.getFileName().toString());
                if (matcher.matches()) {
                    imported += importRegion(info, file, database, writeOptions, Integer.parseInt(matcher.group(1)), Integer.parseInt(matcher.group(2)));
                }
            }
        } catch (IOException | RocksDBException e) {
            throw new RockvilStorageException("Failed to import legacy MCA " + info.type() + " data from " + sourceFolder, e);
        }
        return imported;
    }

    private static int importRegion(
        RegionStorageInfo info,
        Path file,
        RockvilDatabase database,
        WriteOptions writeOptions,
        int regionX,
        int regionZ
    ) throws IOException, RocksDBException {
        int imported = 0;
        try (RandomAccessFile region = new RandomAccessFile(file.toFile(), "r")) {
            for (int localZ = 0; localZ < 32; localZ++) {
                for (int localX = 0; localX < 32; localX++) {
                    CompoundTag tag = readChunk(region, localX, localZ);
                    if (tag != null) {
                        ChunkPos pos = new ChunkPos((regionX << 5) + localX, (regionZ << 5) + localZ);
                        database.putRecord(writeOptions, RockvilRecordKey.binary(info, pos), RockvilNbtCodec.encode(tag));
                        imported++;
                    }
                }
            }
        }
        return imported;
    }

    private static CompoundTag readChunk(RandomAccessFile region, int localX, int localZ) throws IOException {
        int index = localX + localZ * 32;
        region.seek((long) index * Integer.BYTES);
        int location = region.readInt();
        int sectorOffset = location >>> 8;
        int sectorCount = location & 0xFF;
        if (sectorOffset == 0 || sectorCount == 0) {
            return null;
        }

        long offset = (long) sectorOffset * SECTOR_BYTES;
        if (offset + Integer.BYTES + 1 > region.length()) {
            throw new IOException("MCA chunk points outside file at local " + localX + "," + localZ);
        }

        region.seek(offset);
        int length = region.readInt();
        if (length <= 1 || length > sectorCount * SECTOR_BYTES - Integer.BYTES) {
            throw new IOException("Invalid MCA chunk length " + length + " at local " + localX + "," + localZ);
        }
        int compression = region.readUnsignedByte();
        byte[] compressed = new byte[length - 1];
        region.readFully(compressed);

        try (InputStream input = decompress(compression, compressed);
             DataInputStream data = new DataInputStream(input)) {
            return NbtIo.read(data, NbtAccounter.unlimitedHeap());
        }
    }

    private static InputStream decompress(int compression, byte[] payload) throws IOException {
        ByteArrayInputStream input = new ByteArrayInputStream(payload);
        return switch (compression) {
            case 1 -> new GZIPInputStream(input);
            case 2 -> new InflaterInputStream(input);
            case 3 -> input;
            default -> throw new IOException("Unsupported MCA chunk compression id " + compression);
        };
    }
}
