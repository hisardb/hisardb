package io.github.hisardb.point;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * The scan views of a process that are older than {@link ScanRegistry#LEASE}, which only the signs of their clients
 * keep (ADR 0013, "How long a client may read"). RocksDB keeps the old versions of rows for a view, and what that costs
 * on the disk follows the bytes written since its pin. This class bounds these bytes, added over the groups. A group
 * counts once, from its oldest such view, because younger ones need nothing more.
 *
 * <p>It calls one registry at a time and holds only its own monitor, which no registry takes while it holds its own.
 */
final class ExtendedViews {
    /** The part of the volume that may be written while such views stay. The tables can grow by 2.5 times as much. */
    static final int DEFAULT_PERCENT = 4;

    private final List<ScanRegistry> registries = new CopyOnWriteArrayList<>();

    void add(ScanRegistry registry) {
        registries.add(registry);
    }

    /**
     * Ends the oldest extended views until at most {@code limit} bytes were written since the others were pinned. A view
     * in a group without a write since then costs nothing and stays.
     */
    synchronized void enforce(long limit) {
        registries.removeIf(ScanRegistry::isClosed);
        while (true) {
            long written = 0;
            ScanRegistry.Extended oldest = null;
            ScanRegistry holder = null;
            for (var registry : registries) {
                var extended = registry.oldestExtended().orElse(null);
                if (extended == null || extended.written() == 0) {
                    continue;
                }
                written += extended.written();
                if (oldest == null || extended.age() > oldest.age()) {
                    oldest = extended;
                    holder = registry;
                }
            }
            if (written <= limit) {
                return;
            }
            holder.end(oldest);
        }
    }
}
