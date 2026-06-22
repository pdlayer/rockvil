package com.pdlayer.rockvil.storage;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.rocksdb.RocksDBException;

final class RockvilDatabaseRegistry {
    private static final Map<Path, Entry> OPEN_DATABASES = new HashMap<>();

    private RockvilDatabaseRegistry() {
    }

    static synchronized Lease acquire(Path path) throws RocksDBException {
        Path normalized = path.toAbsolutePath().normalize();
        Entry entry = OPEN_DATABASES.get(normalized);
        if (entry == null) {
            RockvilFormatMigrator.migrateIfNeeded(normalized);
            entry = new Entry(RockvilDatabase.open(normalized));
            OPEN_DATABASES.put(normalized, entry);
        }
        entry.references++;
        return new Lease(normalized, entry.database);
    }

    private static synchronized void release(Path path) {
        Entry entry = OPEN_DATABASES.get(path);
        if (entry == null) {
            return;
        }
        entry.references--;
        if (entry.references <= 0) {
            OPEN_DATABASES.remove(path);
            entry.database.close();
        }
    }

    private static final class Entry {
        final RockvilDatabase database;
        int references;

        Entry(RockvilDatabase database) {
            this.database = database;
        }
    }

    static final class Lease implements AutoCloseable {
        private final Path path;
        private final RockvilDatabase database;
        private boolean closed;

        private Lease(Path path, RockvilDatabase database) {
            this.path = path;
            this.database = database;
        }

        RockvilDatabase database() {
            return this.database;
        }

        @Override
        public void close() {
            if (!this.closed) {
                this.closed = true;
                RockvilDatabaseRegistry.release(this.path);
            }
        }
    }
}
