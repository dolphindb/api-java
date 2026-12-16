package com.xxdb;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

/**
 * High-availability failover membership and one-pass order.
 * Package-private so the rule stays out of the public API.
 */
final class HaFailoverOrder {
    static final int MODE_UNKNOWN = -1;
    static final int MODE_DATA = 0;
    static final int MODE_COMPUTE = 4;

    private HaFailoverOrder() {}

    static final class Candidate {
        final String host;
        final int port;
        final int mode;

        Candidate(String host, int port, int mode) {
            this.host = host;
            this.port = port;
            this.mode = mode;
        }

        boolean sameEndpoint(String hostName, int otherPort) {
            return host != null && host.equals(hostName) && port == otherPort;
        }

        boolean sameEndpoint(Candidate other) {
            return other != null && sameEndpoint(other.host, other.port);
        }
    }

    static final class Selection {
        final List<Candidate> nodes;
        final int entryMode;
        final int skipped;
        final boolean roleOrder;

        Selection(List<Candidate> nodes, int entryMode, int skipped, boolean roleOrder) {
            this.nodes = nodes;
            this.entryMode = entryMode;
            this.skipped = skipped;
            this.roleOrder = roleOrder;
        }
    }

    static boolean isServiceMode(int mode) {
        return mode == MODE_DATA || mode == MODE_COMPUTE;
    }

    /**
     * @param existing nodes already collected for this connect, including the entry address
     * @param rows     one row per getClusterPerf record; null host rows are skipped
     */
    static Selection discover(List<Candidate> existing, List<Candidate> rows, String entryHost, int entryPort) {
        List<Candidate> nodes = new ArrayList<Candidate>();
        if (existing != null)
            nodes.addAll(existing);

        boolean foundEntry = false;
        for (int i = 0; i < nodes.size(); i++) {
            if (nodes.get(i).sameEndpoint(entryHost, entryPort)) {
                foundEntry = true;
                break;
            }
        }
        if (!foundEntry)
            nodes.add(new Candidate(entryHost, entryPort, MODE_UNKNOWN));

        int entryMode = MODE_UNKNOWN;
        int skipped = 0;
        if (rows != null) {
            for (int r = 0; r < rows.size(); r++) {
                Candidate row = rows.get(r);
                if (row == null || row.host == null) {
                    skipped++;
                    continue;
                }
                if (row.sameEndpoint(entryHost, entryPort)) {
                    entryMode = row.mode;
                    for (int i = 0; i < nodes.size(); i++) {
                        if (nodes.get(i).sameEndpoint(entryHost, entryPort))
                            nodes.set(i, new Candidate(entryHost, entryPort, row.mode));
                    }
                    continue;
                }
                if (!isServiceMode(row.mode)) {
                    skipped++;
                    continue;
                }
                boolean exists = false;
                for (int i = 0; i < nodes.size(); i++) {
                    if (nodes.get(i).sameEndpoint(row)) {
                        exists = true;
                        break;
                    }
                }
                if (exists) {
                    skipped++;
                    continue;
                }
                nodes.add(row);
            }
        }

        // Drop discovered non-service rows. Keep the entry even when its mode is
        // agent, controller, or standalone: nodes_ is also the reconnect list, and
        // removing the only address disables failover on a single-node server.
        for (int i = nodes.size() - 1; i >= 0; i--) {
            Candidate node = nodes.get(i);
            if (node.sameEndpoint(entryHost, entryPort))
                continue;
            if (node.mode != MODE_UNKNOWN && !isServiceMode(node.mode))
                nodes.remove(i);
        }
        boolean roleOrder = entryMode == MODE_DATA || entryMode == MODE_COMPUTE;
        return new Selection(nodes, entryMode, skipped, roleOrder);
    }

    static List<List<Candidate>> tiers(List<Candidate> nodes, int entryMode) {
        List<List<Candidate>> result = new ArrayList<List<Candidate>>();
        if (entryMode == MODE_DATA || entryMode == MODE_COMPUTE) {
            List<Candidate> preferred = new ArrayList<Candidate>();
            List<Candidate> fallback = new ArrayList<Candidate>();
            if (nodes != null) {
                for (int i = 0; i < nodes.size(); i++) {
                    Candidate node = nodes.get(i);
                    if (node.mode == entryMode)
                        preferred.add(node);
                    else if (isServiceMode(node.mode))
                        fallback.add(node);
                }
            }
            result.add(preferred);
            result.add(fallback);
            return result;
        }

        List<Candidate> flat = new ArrayList<Candidate>();
        if (nodes != null) {
            for (int i = 0; i < nodes.size(); i++) {
                Candidate node = nodes.get(i);
                if (node.mode == MODE_UNKNOWN || isServiceMode(node.mode))
                    flat.add(node);
            }
        }
        result.add(flat);
        return result;
    }

    static List<Candidate> onePass(List<List<Candidate>> tierLists, Random random) {
        List<Candidate> pass = new ArrayList<Candidate>();
        if (tierLists == null)
            return pass;
        for (int t = 0; t < tierLists.size(); t++) {
            List<Candidate> tier = tierLists.get(t);
            List<Candidate> shuffled = new ArrayList<Candidate>();
            if (tier != null)
                shuffled.addAll(tier);
            Collections.shuffle(shuffled, random);
            pass.addAll(shuffled);
        }
        return pass;
    }
}
