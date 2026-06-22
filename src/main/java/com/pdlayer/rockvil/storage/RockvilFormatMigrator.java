package com.pdlayer.rockvil.storage;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Optional;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class RockvilFormatMigrator {
    private static final Logger LOGGER = LoggerFactory.getLogger("Rockvil");

    private RockvilFormatMigrator() {
    }

    static void migrateIfNeeded(Path path) throws RocksDBException {
        if (!java.nio.file.Files.isDirectory(path)) {
            return;
        }

        try (RockvilDatabase database = RockvilDatabase.openUnchecked(path)) {
            byte[] magic = database.metadata(RockvilDatabase.KEY_MAGIC);
            if (magic == null) {
                return;
            }
            if (!Arrays.equals(magic, RockvilDatabase.bytes("ROCKVIL"))) {
                throw new RocksDBException("Not a Rockvil database");
            }

            byte[] version = database.metadata(RockvilDatabase.KEY_FORMAT_VERSION);
            if (Arrays.equals(version, RockvilDatabase.FORMAT_VERSION)) {
                return;
            }
            if (!Arrays.equals(version, RockvilDatabase.LEGACY_FORMAT_VERSION)) {
                throw new RocksDBException("Unsupported Rockvil format version: " + printable(version));
            }

            migrateV1ToV2(database, path);
        }
    }

    private static void migrateV1ToV2(RockvilDatabase database, Path path) throws RocksDBException {
        int migrated = 0;
        try (RocksIterator iterator = database.recordsIterator();
             WriteOptions writeOptions = new WriteOptions()) {
            for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                byte[] oldKey = iterator.key();
                Optional<RockvilRecordKey.LegacyKey> parsed = RockvilRecordKey.parseLegacyText(oldKey);
                if (parsed.isEmpty()) {
                    continue;
                }

                byte[] value = iterator.value();
                ensureMigratableV1Value(path, oldKey, value);
                RockvilRecordKey.LegacyKey key = parsed.get();
                database.putRecord(writeOptions, RockvilRecordKey.binary(key.type(), key.pos()), value);
                database.deleteRecord(writeOptions, oldKey);
                migrated++;
            }
            database.putMetadata(RockvilDatabase.KEY_FORMAT_VERSION, RockvilDatabase.FORMAT_VERSION);
        }
        LOGGER.info("Migrated Rockvil database at {} from v1 to v2 ({} records)", path, migrated);
    }

    private static void ensureMigratableV1Value(Path path, byte[] key, byte[] value) throws RocksDBException {
        if (looksLikeZstd(value)) {
            throw new RocksDBException(
                "Rockvil v1 database at " + path + " uses old value-level zstd records. "
                    + "This build does not include the old external zstd decoder, so v1 cannot be migrated in-game: "
                    + new String(key, StandardCharsets.UTF_8)
            );
        }
        try {
            RockvilNbtCodec.decode(value);
        } catch (IOException e) {
            throw new RocksDBException("Rockvil v1 record is not raw NBT and cannot be migrated: " + new String(key, StandardCharsets.UTF_8));
        }
    }

    private static boolean looksLikeZstd(byte[] value) {
        return value.length >= 4
            && value[0] == 0x28
            && value[1] == (byte) 0xB5
            && value[2] == 0x2F
            && value[3] == (byte) 0xFD;
    }

    private static String printable(byte[] value) {
        return value == null ? "<missing>" : new String(value, StandardCharsets.UTF_8);
    }
}
