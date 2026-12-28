package io.github.hisardb.point;

import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.Cache;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;

/**
 * What a store may use of the memory of its process, and whether it compacts by itself. Without a cache, the store keeps the defaults of RocksDB, as a voter
 * does that has its process for itself.
 *
 * @param blockCache the cache of all stores of the process, or null
 * @param memtableBytes how much this store's memtables may hold before it flushes
 * @param holdsCompaction whether the store opens without RocksDB's own compactions, until
 *     {@link RocksPointStore#releaseCompaction}
 */
record StoreMemory(Cache blockCache, long memtableBytes, boolean holdsCompaction) {
    static final StoreMemory DEFAULTS = new StoreMemory(null, 0);

    StoreMemory(Cache blockCache, long memtableBytes) {
        this(blockCache, memtableBytes, false);
    }

    StoreMemory holdingCompaction() {
        return new StoreMemory(blockCache, memtableBytes, true);
    }

    DBOptions apply(DBOptions options) {
        return blockCache == null ? options : options.setDbWriteBufferSize(memtableBytes);
    }

    /**
     * Index and filter blocks lie in the cache too: outside it they grow with the data and no limit holds them. The size
     * of one memtable also sets the size of its first allocation, so it stays below the store's share.
     */
    ColumnFamilyOptions apply(ColumnFamilyOptions options) {
        if (holdsCompaction) {
            options.setDisableAutoCompactions(true);
        }
        if (blockCache == null) {
            return options;
        }
        return options.setWriteBufferSize(Math.min(options.writeBufferSize(), memtableBytes))
                .setTableFormatConfig(new BlockBasedTableConfig().setBlockCache(blockCache)
                        .setCacheIndexAndFilterBlocks(true).setCacheIndexAndFilterBlocksWithHighPriority(true)
                        .setPinL0FilterAndIndexBlocksInCache(true));
    }
}
