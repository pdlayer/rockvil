package com.pdlayer.rockvil.storage;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.chunk.storage.RegionStorageInfo;

public final class RockvilRecordKey {
    private static final byte KEY_VERSION = 2;
    private static final int KEY_SIZE = 10;

    private RockvilRecordKey() {
    }

    public static byte[] binary(RegionStorageInfo info, ChunkPos pos) {
        ByteBuffer buffer = ByteBuffer.allocate(KEY_SIZE);
        buffer.put(KEY_VERSION);
        buffer.put(typeId(info.type()));
        buffer.putLong(pos.pack());
        return buffer.array();
    }

    public static byte[] binary(String type, ChunkPos pos) {
        ByteBuffer buffer = ByteBuffer.allocate(KEY_SIZE);
        buffer.put(KEY_VERSION);
        buffer.put(typeId(type));
        buffer.putLong(pos.pack());
        return buffer.array();
    }

    public static byte[] legacyText(RegionStorageInfo info, ChunkPos pos) {
        String dimension = info.dimension().identifier().toString();
        String key = "v1/" + dimension + "/" + info.type() + "/" + pos.x() + "/" + pos.z();
        return key.getBytes(StandardCharsets.UTF_8);
    }

    public static String typeName(byte typeId) {
        return switch (typeId) {
            case 1 -> "chunk";
            case 2 -> "entities";
            case 3 -> "poi";
            default -> "unknown";
        };
    }

    public static boolean isBinary(byte[] key) {
        return key.length == KEY_SIZE && key[0] == KEY_VERSION;
    }

    public static String binaryType(byte[] key) {
        return typeName(key[1]);
    }

    public static Optional<LegacyKey> parseLegacyText(byte[] rawKey) {
        String key = new String(rawKey, StandardCharsets.UTF_8);
        if (!key.startsWith("v1/")) {
            return Optional.empty();
        }

        int lastSlash = key.lastIndexOf('/');
        if (lastSlash <= 0) {
            return Optional.empty();
        }
        int secondLastSlash = key.lastIndexOf('/', lastSlash - 1);
        if (secondLastSlash <= 0) {
            return Optional.empty();
        }
        int thirdLastSlash = key.lastIndexOf('/', secondLastSlash - 1);
        if (thirdLastSlash <= 0) {
            return Optional.empty();
        }

        try {
            String type = key.substring(thirdLastSlash + 1, secondLastSlash);
            int x = Integer.parseInt(key.substring(secondLastSlash + 1, lastSlash));
            int z = Integer.parseInt(key.substring(lastSlash + 1));
            return Optional.of(new LegacyKey(type, new ChunkPos(x, z)));
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    private static byte typeId(String type) {
        return switch (type) {
            case "chunk" -> 1;
            case "entities" -> 2;
            case "poi" -> 3;
            default -> throw new IllegalArgumentException("Unsupported Rockvil record type: " + type);
        };
    }

    public record LegacyKey(String type, ChunkPos pos) {
    }
}
