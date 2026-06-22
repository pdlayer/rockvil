package com.pdlayer.rockvil.storage;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import net.minecraft.world.level.chunk.storage.RegionStorageInfo;

final class RockvilManifest {
    static final String FILE_NAME = "rockvil.json";
    private static final String FORMAT_VERSION = "\"formatVersion\": 2";
    private static final String STORAGE = "\"storage\": \"rocksdb-zstd\"";

    private RockvilManifest() {
    }

    static void ensure(Path dimensionRoot, RegionStorageInfo info) {
        Path marker = dimensionRoot.resolve(FILE_NAME);
        try {
            Files.createDirectories(dimensionRoot);
            if (Files.exists(marker)) {
                validate(marker);
                return;
            }
            Files.writeString(marker, contents(info), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new RockvilStorageException("Failed to create Rockvil manifest at " + marker, e);
        }
    }

    static boolean exists(Path dimensionRoot) {
        return Files.exists(dimensionRoot.resolve(FILE_NAME));
    }

    private static void validate(Path marker) throws IOException {
        String contents = Files.readString(marker, StandardCharsets.UTF_8);
        if (!contents.contains(FORMAT_VERSION) || !contents.contains(STORAGE)) {
            throw new RockvilStorageException("Invalid Rockvil manifest at " + marker, null);
        }
    }

    private static String contents(RegionStorageInfo info) {
        return "{\n"
            + "  \"format\": \"rockvil\",\n"
            + "  \"formatVersion\": 2,\n"
            + "  \"storage\": \"rocksdb-zstd\",\n"
            + "  \"level\": \"" + escape(info.level()) + "\",\n"
            + "  \"dimension\": \"" + escape(info.dimension().identifier().toString()) + "\"\n"
            + "}\n";
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
