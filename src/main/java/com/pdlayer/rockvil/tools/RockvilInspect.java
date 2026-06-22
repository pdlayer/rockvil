package com.pdlayer.rockvil.tools;

import com.pdlayer.rockvil.storage.RockvilDatabase;
import com.pdlayer.rockvil.storage.RockvilRecordKey;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.rocksdb.RocksIterator;

public final class RockvilInspect {
    private RockvilInspect() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.err.println("Usage: RockvilInspect <rockvil-db-path>");
            System.exit(2);
        }

        try (RockvilDatabase database = RockvilDatabase.openReadOnly(Path.of(args[0]))) {
            Map<String, Integer> counts = new HashMap<>();
            try (RocksIterator iterator = database.recordsIterator()) {
                for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                    byte[] rawKey = iterator.key();
                    if (RockvilRecordKey.isBinary(rawKey)) {
                        counts.merge(RockvilRecordKey.binaryType(rawKey), 1, Integer::sum);
                        continue;
                    }

                    String key = new String(rawKey, StandardCharsets.UTF_8);
                    if (key.startsWith("v1/")) {
                        String[] parts = key.split("/");
                        if (parts.length >= 5) {
                            counts.merge(parts[2], 1, Integer::sum);
                        }
                    }
                }
            }
            counts.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> System.out.println(entry.getKey() + "=" + entry.getValue()));
        }
    }
}
