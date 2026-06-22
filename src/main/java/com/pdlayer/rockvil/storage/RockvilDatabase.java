package com.pdlayer.rockvil.storage;

import com.pdlayer.rockvil.RockvilNative;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteOptions;

public final class RockvilDatabase implements AutoCloseable {
    static final byte[] CF_METADATA = bytes("metadata");
    static final byte[] CF_RECORDS = bytes("records");
    static final byte[] KEY_MAGIC = bytes("rockvil:magic");
    static final byte[] KEY_FORMAT_VERSION = bytes("rockvil:format_version");
    private static final byte[] MAGIC = bytes("ROCKVIL");
    static final byte[] FORMAT_VERSION = bytes("2");
    static final byte[] LEGACY_FORMAT_VERSION = bytes("1");

    private final DBOptions dbOptions;
    private final ColumnFamilyOptions columnFamilyOptions;
    private final BlockBasedTableConfig tableConfig;
    private final List<ColumnFamilyHandle> handles;
    private final RocksDB db;
    private final RockvilColumnFamilies columnFamilies;
    private final boolean readOnly;

    private RockvilDatabase(
        DBOptions dbOptions,
        ColumnFamilyOptions columnFamilyOptions,
        BlockBasedTableConfig tableConfig,
        List<ColumnFamilyHandle> handles,
        RocksDB db,
        boolean readOnly
    ) {
        this.dbOptions = dbOptions;
        this.columnFamilyOptions = columnFamilyOptions;
        this.tableConfig = tableConfig;
        this.handles = handles;
        this.db = db;
        this.readOnly = readOnly;
        this.columnFamilies = new RockvilColumnFamilies(findHandle(CF_METADATA), findHandle(CF_RECORDS));
    }

    public static RockvilDatabase open(Path path) throws RocksDBException {
        return open(path, false);
    }

    public static RockvilDatabase openReadOnly(Path path) throws RocksDBException {
        return open(path, true);
    }

    static RockvilDatabase openUnchecked(Path path) throws RocksDBException {
        return open(path, false, false);
    }

    private static RockvilDatabase open(Path path, boolean readOnly) throws RocksDBException {
        return open(path, readOnly, true);
    }

    private static RockvilDatabase open(Path path, boolean readOnly, boolean validateMetadata) throws RocksDBException {
        RockvilNative.load();
        if (!readOnly) {
            createDirectories(path);
        }
        RockvilRocksTuning.log();
        DBOptions dbOptions = RockvilRocksTuning.dbOptions(readOnly);
        BlockBasedTableConfig tableConfig = RockvilRocksTuning.tableConfig();
        ColumnFamilyOptions columnFamilyOptions = RockvilRocksTuning.columnFamilyOptions(tableConfig);
        List<ColumnFamilyDescriptor> descriptors = List.of(
            new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, columnFamilyOptions),
            new ColumnFamilyDescriptor(CF_METADATA, columnFamilyOptions),
            new ColumnFamilyDescriptor(CF_RECORDS, columnFamilyOptions)
        );
        List<ColumnFamilyHandle> handles = new ArrayList<>();
        RocksDB db = readOnly
            ? RocksDB.openReadOnly(dbOptions, path.toString(), descriptors, handles)
            : RocksDB.open(dbOptions, path.toString(), descriptors, handles);
        RockvilDatabase database = new RockvilDatabase(dbOptions, columnFamilyOptions, tableConfig, handles, db, readOnly);
        if (validateMetadata) {
            database.initializeMetadata();
        }
        return database;
    }

    public RocksDB db() {
        return this.db;
    }

    public RocksIterator recordsIterator() {
        return this.db.newIterator(this.columnFamilies.records);
    }

    public byte[] getRecord(byte[] key) throws RocksDBException {
        return this.db.get(this.columnFamilies.records, key);
    }

    public void putRecord(WriteOptions options, byte[] key, byte[] value) throws RocksDBException {
        this.db.put(this.columnFamilies.records, options, key, value);
    }

    public void deleteRecord(WriteOptions options, byte[] key) throws RocksDBException {
        this.db.delete(this.columnFamilies.records, options, key);
    }

    public boolean hasMetadata(String key) throws RocksDBException {
        return this.db.get(this.columnFamilies.metadata, bytes(key)) != null;
    }

    public void putMetadata(String key, String value) throws RocksDBException {
        this.db.put(this.columnFamilies.metadata, bytes(key), bytes(value));
    }

    byte[] metadata(byte[] key) throws RocksDBException {
        return this.db.get(this.columnFamilies.metadata, key);
    }

    void putMetadata(byte[] key, byte[] value) throws RocksDBException {
        this.db.put(this.columnFamilies.metadata, key, value);
    }

    RockvilColumnFamilies columnFamilies() {
        return this.columnFamilies;
    }

    private void initializeMetadata() throws RocksDBException {
        byte[] magic = this.db.get(this.columnFamilies.metadata, KEY_MAGIC);
        if (magic == null) {
            if (this.readOnly) {
                throw new RocksDBException("Missing Rockvil database metadata");
            }
            this.db.put(this.columnFamilies.metadata, KEY_MAGIC, MAGIC);
            this.db.put(this.columnFamilies.metadata, KEY_FORMAT_VERSION, FORMAT_VERSION);
            return;
        }

        if (!java.util.Arrays.equals(magic, MAGIC)) {
            throw new RocksDBException("Not a Rockvil database");
        }

        byte[] version = this.db.get(this.columnFamilies.metadata, KEY_FORMAT_VERSION);
        if (!java.util.Arrays.equals(version, FORMAT_VERSION)) {
            throw new RocksDBException("Unsupported Rockvil format version");
        }
    }

    private ColumnFamilyHandle findHandle(byte[] name) {
        for (ColumnFamilyHandle handle : this.handles) {
            try {
                if (java.util.Arrays.equals(handle.getName(), name)) {
                    return handle;
                }
            } catch (RocksDBException e) {
                throw new IllegalStateException("Failed to inspect RocksDB column family", e);
            }
        }
        throw new IllegalStateException("Missing RocksDB column family: " + new String(name, StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        for (ColumnFamilyHandle handle : this.handles) {
            handle.close();
        }
        this.db.close();
        this.columnFamilyOptions.close();
        this.dbOptions.close();
    }

    static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static void createDirectories(Path path) throws RocksDBException {
        try {
            Files.createDirectories(path);
        } catch (java.io.IOException e) {
            throw new RocksDBException("Failed to create Rockvil database directory: " + path);
        }
    }
}
