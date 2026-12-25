import java.util.*;

/**
 * Model of ADR 0014 (M2B-01): a range has a line of Raft groups, and each ends with an entry that names its successor.
 * Raft inside one group is abstract: atomic elections of two voters and atomic appends whose answer can be lost. Every
 * committed entry counts as an acknowledgement. Written by the independent review of the ADR; the option "record" is the
 * rule that the ADR took over. See docs/research/2026-12-25-membership-change.md for the runs.
 *
 * <p>Arguments: nodes=, groups= (the longest line), term=, writes=, losses= (disks), dirs= (single directories of a
 * group), props= (Succeed entries), limit= (states), off=RULE,... (leaves rules out), record (one record for each range
 * keeps the highest number begun), live fix (counts states in which the range is stuck; "fix" lets every voter that
 * applied the end give its state), notrace, random=SECONDS seed= (random walks instead of all states).
 */
public final class SuccessionModel {
    // ---- interned data
    record Entry(int g, int term, int kind, int who, int succ) {} // kind 0 start entry, 1 write, 2 Succeed
    static final ArrayList<Entry> ent = new ArrayList<>(); static final ArrayList<Integer> par = new ArrayList<>();
    static final ArrayList<Integer> len = new ArrayList<>(); static final HashMap<List<Object>, Integer> seqs = new HashMap<>();
    static int append(int p, Entry e) {
        return seqs.computeIfAbsent(List.of(p, e), k -> { ent.add(e); par.add(p); len.add(p < 0 ? 0 : len.get(p) + 1); return ent.size() - 1; });
    }
    static int at(int s, int l) { while (len.get(s) > l) s = par.get(s); return s; }
    static boolean prefix(int a, int b) { return len.get(a) <= len.get(b) && at(b, len.get(a)) == a; }
    record Group(int pred, int no, List<Integer> voters) {} // voter = node*8+inc
    static final ArrayList<Group> groups = new ArrayList<>(); static final HashMap<Group, Integer> gid = new HashMap<>();
    static int group(Group g) { return gid.computeIfAbsent(g, k -> { groups.add(g); return groups.size() - 1; }); }
    /** the first Succeed of group g in s, or -1 */
    static int end(int s, int g) {
        int r = -1; for (int x = s; x >= 0; x = par.get(x)) { var e = ent.get(x); if (e.g < 0) break; if (e.g == g && e.kind == 2) r = x; }
        return r;
    }
    // ---- state
    static final int G = 0, ST = 1, TERM = 2, VOTE = 3, TIP = 4, COM = 5, BASE = 6, LEAD = 7, MARK = 8, W = 9;
    static final class State {
        int[] inc, rec; int down; int acked; int writes, losses, dirLosses, props; ArrayList<int[]>[] d;
        @SuppressWarnings("unchecked") State(int n) { inc = new int[n]; rec = new int[n]; d = new ArrayList[n]; for (int i = 0; i < n; i++) d[i] = new ArrayList<>(); }
        State copy() { var s = new State(inc.length); s.inc = inc.clone(); s.rec = rec.clone(); s.down = down; s.acked = acked; s.writes = writes; s.losses = losses; s.dirLosses = dirLosses; s.props = props;
            for (int i = 0; i < d.length; i++) for (var x : d[i]) s.d[i].add(x.clone()); return s; }
        int[] dir(int n, int g) { for (var x : d[n]) if (x[G] == g) return x; return null; }
        int[] key() { int c = 6 + inc.length * 3; for (var l : d) c += l.size() * W; int[] k = new int[c]; int p = 0;
            k[p++] = down; k[p++] = acked; k[p++] = writes; k[p++] = losses; k[p++] = dirLosses; k[p++] = props;
            for (int i = 0; i < inc.length; i++) { k[p++] = inc[i]; k[p++] = rec[i]; k[p++] = d[i].size(); d[i].sort((a, b) -> a[G] - b[G]); for (var x : d[i]) for (int v : x) k[p++] = v; } return k; }
    }
    static State of(int[] k, int n) { var s = new State(n); int p = 0; s.down = k[p++]; s.acked = k[p++]; s.writes = k[p++]; s.losses = k[p++]; s.dirLosses = k[p++]; s.props = k[p++];
        for (int i = 0; i < n; i++) { s.inc[i] = k[p++]; s.rec[i] = k[p++]; int c = k[p++]; for (int j = 0; j < c; j++) { s.d[i].add(Arrays.copyOfRange(k, p, p + W)); p += W; } } return s; }
    // ---- options
    static int N = 4, MAXTERM = 3, MAXNO = 3, WRITES = 0, LOSSES = 1, DIRLOSSES = 0, PROPS = 2; static long LIMIT = 20_000_000;
    static Set<String> off = new HashSet<>(); static boolean live, liveFix, liveRun, notrace; static int random; static long seed = 7; static boolean oldest, chain, record; static boolean barred(State s, int n, int g) { if (record) return !off("MARK") && s.rec[n] >= groups.get(g).no; for (var z : s.d[n]) if (z[MARK] >= 0 && groups.get(z[MARK]).no >= groups.get(g).no) return true; return false; }
    static boolean off(String r) { return off.contains(r); }
    static String bad;

    static int id(State s, int n) { return off("R4") ? n * 8 : n * 8 + s.inc[n]; }
    static boolean named(State s, int n, int g) { return off("R2") || groups.get(g).voters.contains(id(s, n)); }
    static boolean isDown(State s, int n) { return (s.down >> n & 1) != 0; }
    /** Whether node n still takes part in group g with directory x. */
    static boolean runs(State s, int n, int[] x) {
        if (isDown(s, n) || x[ST] == 0) return false;
        if (!live) return true; // for safety an old division may run for ever
        int e = end(at(x[TIP], x[COM]), x[G]); if (e < 0) return true;
        int g = ent.get(e).succ; if (liveRun) return true;
        if (!named(s, n, g)) return false; // "A voter that is not named stops"
        return s.dir(n, g) == null && x[MARK] < 0;
    }
    /** Groups that a live node can tell about. */
    static Set<Integer> facts(State s) { var f = new TreeSet<Integer>();
        for (int n = 0; n < N; n++) if (!isDown(s, n)) for (var x : s.d[n]) { if (x[G] > 0) f.add(x[G]); int e = end(at(x[TIP], x[COM]), x[G]); if (e >= 0) f.add(ent.get(e).succ); } return f; }
    static int[] top(State s, int n) { int[] t = null; for (var x : s.d[n]) if (t == null || groups.get(x[G]).no > groups.get(t[G]).no) t = x; return t; }

    static void ack(State s, int g, int before, int[] l) {
        int c = l[TIP]; int e = off("R1") ? -1 : end(c, g); if (e >= 0) c = e;
        if (len.get(c) <= before) return; // nothing new had an effect
        // An entry that is part of what was acknowledged before was proposed before it: a late answer to it is right.
        if (prefix(c, s.acked)) return;
        if (!prefix(s.acked, c)) bad = "group " + g + " no " + groups.get(g).no + " acknowledges " + show(c) + " but acknowledged was " + show(s.acked);
        s.acked = c;
    }
    static String show(int s) { var b = new StringBuilder(); var l = new ArrayList<String>(); for (int x = s; x >= 0; x = par.get(x)) { var e = ent.get(x); if (e.g < 0) break;
        l.add("g" + e.g + "t" + e.term + (e.kind == 0 ? "L" + e.who : e.kind == 1 ? "W" + e.who : "S>g" + e.succ)); } Collections.reverse(l); return l.toString(); }
    interface Out { void to(State s, String what); }

    static void next(State s, int maxTerm, boolean faults, Out o) {
        for (int i = 0; i < N; i++) { if (isDown(s, i)) continue;
            for (var x : s.d[i]) { int g = x[G]; var grp = groups.get(g);
                if (runs(s, i, x)) {
                    if (x[LEAD] == 0 || !faults) for (int up = 0; up < 2; up++) for (int j = 0; j < N; j++) if (j != i) { var y = s.dir(j, g); if (y == null || !runs(s, j, y)) continue;
                        int t = up == 0 ? x[TERM] + 1 : y[TERM] + 1; if (t > maxTerm || up == 1 && y[TERM] <= x[TERM]) continue; if (y[TERM] > t || (y[TERM] == t && y[VOTE] != -1 && y[VOTE] != i)) continue;
                        int lx = ent.get(x[TIP]).term, ly = ent.get(y[TIP]).term; if (lx < ly || (lx == ly && len.get(x[TIP]) < len.get(y[TIP]))) continue;
                        var c = s.copy(); var a = c.dir(i, g); var b = c.dir(j, g); if (b[TERM] < t) b[LEAD] = 0; a[TERM] = b[TERM] = t; a[VOTE] = b[VOTE] = i; a[LEAD] = 1;
                        a[TIP] = append(a[TIP], new Entry(g, t, 0, i, -1)); o.to(c, "elect n" + i + " in g" + g + " term " + t + " by n" + j); }
                    if (x[LEAD] == 1) {
                        for (int j = 0; j < N; j++) if (j != i) { var y = s.dir(j, g); if (y == null || !runs(s, j, y) || y[TERM] > x[TERM] || (y[TERM] == x[TERM] && y[LEAD] == 1)) continue;
                            boolean news = y[TIP] != x[TIP] || y[TERM] < x[TERM];
                            for (int ok = 0; ok < 2; ok++) { if (ok == 0 && !news) continue; if (ok == 1 && x[COM] >= len.get(x[TIP]) && !news) continue;
                                var c = s.copy(); var a = c.dir(i, g); var b = c.dir(j, g); if (b[TERM] < a[TERM]) { b[TERM] = a[TERM]; b[VOTE] = -1; b[LEAD] = 0; } b[TIP] = a[TIP];
                                if (b[COM] > len.get(b[TIP])) b[COM] = len.get(b[TIP]);
                                if (ok == 1) { int before = a[COM]; a[COM] = len.get(a[TIP]); ack(c, g, before, a); }
                                o.to(c, "append g" + g + " n" + i + ">n" + j + (ok == 1 ? " committed " : " answer lost ") + show(x[TIP])); }
                            if (y[TERM] == x[TERM] && y[COM] < x[COM] && len.get(y[TIP]) >= x[COM] && at(y[TIP], x[COM]) == at(x[TIP], x[COM])) { var c = s.copy(); c.dir(j, g)[COM] = x[COM]; o.to(c, "n" + j + " learns commit " + x[COM] + " in g" + g); }
                        }
                        if (faults) {
                            if (s.writes < WRITES) { var c = s.copy(); c.writes++; var a = c.dir(i, g); a[TIP] = append(a[TIP], new Entry(g, a[TERM], 1, c.writes, -1)); o.to(c, "write at n" + i + " in g" + g); }
                            if (grp.no < MAXNO && s.props < PROPS) for (int r = 0; r < 3; r++) for (int m = 0; m < N; m++) {
                                int nid = id(s, m); if (grp.voters.contains(nid)) continue; boolean clash = false; for (int q = 0; q < 3; q++) if (q != r && grp.voters.get(q) / 8 == m) clash = true; if (clash) continue;
                                if (isDown(s, m)) continue;
                                var v = new ArrayList<>(grp.voters); v.set(r, nid); Collections.sort(v); int ng = group(new Group(g, grp.no + 1, v));
                                var c = s.copy(); c.props++; var a = c.dir(i, g); a[TIP] = append(a[TIP], new Entry(g, a[TERM], 2, i, ng)); o.to(c, "n" + i + " proposes Succeed g" + g + ">g" + ng + " voters " + v); }
                        }
                    }
                }
                // decision 4, a voter that stays: the state at S from its own store
                int e = end(at(x[TIP], x[COM]), g);
                if (e >= 0) { int ng = ent.get(e).succ; if (named(s, i, ng) && s.dir(i, ng) == null && (chain || record ? !barred(s, i, ng) : x[MARK] < 0 || off("MARK")) && top(s, i) == x) {
                    var c = s.copy(); int b = off("EXACT") ? at(x[TIP], x[COM]) : e; c.d[i].add(new int[] {ng, 0, ent.get(b).term, -1, b, len.get(b), len.get(b), 0, -1}); o.to(c, "n" + i + " creates g" + ng + " at " + show(b)); } }
                if (x[ST] == 0) { var c = s.copy(); var a = c.dir(i, g); a[ST] = 1; c.rec[i] = Math.max(c.rec[i], grp.no); for (var z : c.d[i]) if (z != a && (z[MARK] < 0 || chain && groups.get(z[MARK]).no < grp.no) && groups.get(z[G]).no < grp.no) z[MARK] = g; o.to(c, "n" + i + " marks and starts g" + g); }
                // decision 7
                if (x[ST] == 1 && grp.no > 1 && x[COM] > 0 && ent.get(at(x[TIP], x[COM])).g == g) for (var z : s.d[i]) if (groups.get(z[G]).no < grp.no) { var c = s.copy(); c.d[i].removeIf(q -> oldest ? groups.get(q[G]).no <= groups.get(z[G]).no : q[G] == z[G]); o.to(c, "n" + i + " deletes the directory of g" + z[G]); }
                if (faults && s.dirLosses < DIRLOSSES && grp.no > 1) { var c = s.copy(); c.dirLosses++; c.d[i].removeIf(q -> q[G] == g); if (c.d[i].isEmpty() && !off("NODEID")) c.inc[i]++; o.to(c, "n" + i + " LOSES the directory of g" + g); }
            }
            // a base of the new group
            for (int g : facts(s)) if (named(s, i, g) && s.dir(i, g) == null) { var t = top(s, i); if (t != null && groups.get(t[G]).no >= groups.get(g).no) continue;
                boolean marked = false; for (var z : s.d[i]) if (z[MARK] >= 0 && z[MARK] == g) marked = true; if (chain || record ? barred(s, i, g) : marked && !off("MARK")) continue;
                if (off("R3")) { int b = t == null ? 0 : t[TIP]; var c = s.copy(); c.rec[i] = Math.max(c.rec[i], groups.get(g).no); for (var z : c.d[i]) z[MARK] = g; c.d[i].add(new int[] {g, 1, ent.get(b).term, -1, b, len.get(b), len.get(b), 0, -1}); o.to(c, "n" + i + " begins g" + g + " with its own state " + show(b)); }
                for (int k = 0; k < N; k++) if (k != i && !isDown(s, k)) { var y = s.dir(k, g); int b = -1;
                    if (y != null && y[ST] == 1) b = at(y[TIP], y[COM]);
                    else if (liveFix) for (var z : s.d[k]) { int e = end(at(z[TIP], z[COM]), z[G]); if (e >= 0 && ent.get(e).succ == g) b = e; }
                    if (b < 0) continue;
                    var c = s.copy(); c.rec[i] = Math.max(c.rec[i], groups.get(g).no); for (var z : c.d[i]) if (z[MARK] < 0 || chain && groups.get(z[MARK]).no < groups.get(g).no) z[MARK] = g; c.d[i].add(new int[] {g, 1, ent.get(b).term, -1, b, len.get(b), len.get(b), 0, -1}); o.to(c, "n" + i + " fetches the base of g" + g + " from n" + k + " " + show(b)); } }
            if (off("FIRSTC") && i < 3 && s.dir(i, 0) == null) { boolean free = true; for (int k = 0; k < 3; k++) if (k != i) { var y = s.dir(k, 0); if (isDown(s, k) || y != null && y[COM] > 0) free = false; }
                if (free) { var c = s.copy(); c.d[i].add(new int[] {0, 1, 0, -1, 0, 0, 0, 0, -1}); o.to(c, "n" + i + " starts empty in g0, both others have committed nothing"); } }
            if (off("R4") && s.d[i].isEmpty() && groups.get(0).voters.contains(id(s, i))) { var c = s.copy(); c.d[i].add(new int[] {0, 1, 0, -1, 0, 0, 0, 0, -1}); o.to(c, "n" + i + " starts empty in g0"); }
            if (faults && s.losses < LOSSES) {
                if (!s.d[i].isEmpty()) { var c = s.copy(); c.losses++; c.d[i].clear(); c.rec[i] = 0; c.inc[i]++; o.to(c, "n" + i + " LOSES ITS DISK"); }
                if (live) { var c = s.copy(); c.losses++; c.down |= 1 << i; for (var z : c.d[i]) z[LEAD] = 0; o.to(c, "n" + i + " GOES DOWN"); }
            }
        }
    }
    static State initial() { var s = new State(N); append(-1, new Entry(-1, 0, 0, 0, -1)); group(new Group(-1, 1, List.of(0, 8, 16)));
        for (int i = 0; i < 3; i++) s.d[i].add(new int[] {0, 1, 0, -1, 0, 0, 0, 0, -1}); return s; }

    // ---- 128-bit fingerprints
    static long h(int[] k, long seed) { long x = seed; for (int v : k) { x ^= v + 0x9E3779B97F4A7C15L + (x << 6) + (x >>> 2); x *= 0xff51afd7ed558ccdL; x ^= x >>> 32; } return x; }
    static final class Fp { long[] a = new long[1 << 21]; int n; boolean add(long p, long q) { if (p == 0) p = 1; if (n * 3L > a.length) grow(); return put(p, q); }
        boolean put(long p, long q) { int m = a.length / 2 - 1, i = (int) (p ^ p >>> 32) & m; while (a[2 * i] != 0) { if (a[2 * i] == p && a[2 * i + 1] == q) return false; i = i + 1 & m; } a[2 * i] = p; a[2 * i + 1] = q; n++; return true; }
        void grow() { long[] o = a; a = new long[o.length * 2]; n = 0; for (int i = 0; i < o.length; i += 2) if (o[i] != 0) put(o[i], o[i + 1]); } }

    /** Without further faults and with enough terms: can the range acknowledge something new? */
    static boolean canProgress(State s, int budget) {
        var seen = new HashSet<List<Integer>>(); var q = new ArrayDeque<int[]>(); q.push(s.key()); int max = 0; for (var l : s.d) for (var x : l) max = Math.max(max, x[TERM]);
        int from = s.acked; boolean[] ok = {false}; final int mt = max + 3;
        while (!q.isEmpty() && !ok[0]) { if (seen.size() > budget) throw new IllegalStateException("budget"); var c = of(q.pop(), N);
            next(c, mt, false, (t, w) -> { if (t.acked != from && ent.get(t.acked).kind != 2) { ok[0] = true; return; } var k = t.key(); var l = new ArrayList<Integer>(k.length); for (int v : k) l.add(v); if (seen.add(l)) q.push(k); }); }
        return ok[0];
    }
    public static void main(String[] a) {
        for (String x : a) { var kv = x.split("="); switch (kv[0]) { case "off" -> off.addAll(List.of(kv[1].split(","))); case "term" -> MAXTERM = Integer.parseInt(kv[1]); case "groups" -> MAXNO = Integer.parseInt(kv[1]);
            case "writes" -> WRITES = Integer.parseInt(kv[1]); case "losses" -> LOSSES = Integer.parseInt(kv[1]); case "dirs" -> DIRLOSSES = Integer.parseInt(kv[1]); case "props" -> PROPS = Integer.parseInt(kv[1]);
            case "nodes" -> N = Integer.parseInt(kv[1]); case "limit" -> LIMIT = Long.parseLong(kv[1]); case "notrace" -> notrace = true; case "live" -> live = true; case "fix" -> liveFix = true; case "run" -> liveRun = true; case "seed" -> seed = Long.parseLong(kv[1]); case "chain" -> chain = true; case "record" -> record = true; case "oldest" -> oldest = true; case "random" -> random = Integer.parseInt(kv[1]); default -> throw new IllegalArgumentException(x); } }
        if (random > 0) { walk(String.join(" ", a)); return; }
        long t0 = System.nanoTime(); var seen = new Fp(); record Node(int[] k, Node up, String what, int depth) {} var q = new ArrayDeque<Node>(); var s0 = initial(); var k0 = s0.key(); seen.add(h(k0, 1), h(k0, 77)); q.add(new Node(k0, null, "start", 0));
        long edges = 0; int depth = 0; int stuck = 0; long checked = 0; Node[] hit = {null};
        while (!q.isEmpty()) { var n = q.poll(); depth = n.depth; var s = of(n.k, N); long[] e = {0};
            if (live && s.losses > 0) { checked++; if (!canProgress(s, 2_000_000)) { stuck++; if (stuck == 1) { System.out.println("STUCK at depth " + n.depth); trace(n.k, n.up == null ? null : n, x -> ((Node) x).up, x -> ((Node) x).what); } } }
            next(s, MAXTERM, true, (t, w) -> { e[0]++; if (hit[0] != null) return; if (bad != null) { hit[0] = new Node(t.key(), n, w, n.depth + 1); return; } var k = t.key(); if (seen.add(h(k, 1), h(k, 77))) { if (n.depth == 0 && !w.startsWith("elect n0 in g0 term 1 by n1") && !w.startsWith("n0 ")) return; q.add(new Node(k, notrace ? null : n, w, n.depth + 1)); } });
            edges += e[0];
            if (hit[0] != null) { System.out.println("VIOLATION at depth " + hit[0].depth + ": " + bad); trace(null, hit[0], x -> ((Node) x).up, x -> ((Node) x).what); break; }
            if (seen.n > LIMIT) { System.out.println("LIMIT reached, incomplete, depth fully done " + (depth - 1)); break; } }
        System.out.println(String.join(" ", a) + " | states " + seen.n + " edges " + edges + " depth " + depth + " queue " + q.size() + (live ? " checked " + checked + " stuck " + stuck : "") + " groups " + groups.size() + " s " + (System.nanoTime() - t0) / 1_000_000_000);
    }
    static void walk(String name) { var r = new Random(seed); long steps = 0, runs = 0, acks3 = 0, until = System.nanoTime() + random * 1_000_000_000L; int[] reached = new int[9];
        while (System.nanoTime() < until && bad == null) { var s = initial(); runs++; var what = new ArrayList<String>(); int no = 1;
            for (int i = 0; i < 120 && bad == null; i++) { State[] pick = {null}; String[] w = {null}; int[] n = {0}; next(s, MAXTERM, true, (t, x) -> { int weight = x.contains("LOSES") ? 1 : x.contains("proposes") ? 2 : 6; n[0] += weight; if (bad != null && w[0] != null && w[0].startsWith("!")) return; if (bad != null) { w[0] = "!" + x; pick[0] = t; return; } if (r.nextInt(n[0]) < weight) { pick[0] = t; w[0] = x; } });
                if (pick[0] == null) break; s = pick[0]; what.add(w[0]); steps++; if (ent.get(s.acked).kind == 0 && s.acked > 0) no = Math.max(no, groups.get(ent.get(s.acked).g).no); }
            reached[no]++; if (bad != null) { System.out.println("VIOLATION in run " + runs + " step " + what.size() + ": " + bad); for (String x : what) if (!x.contains("learns") ) System.out.println("  " + x); } }
        System.out.println(name + " | runs " + runs + " steps " + steps + " runs by highest group that acknowledged " + Arrays.toString(reached)); }
    static void trace(int[] k, Object n, java.util.function.Function<Object, Object> up, java.util.function.Function<Object, String> what) { var l = new ArrayList<String>(); for (Object x = n; x != null; x = up.apply(x)) l.add(what.apply(x)); Collections.reverse(l); for (int i = 0; i < l.size(); i++) System.out.println("  " + i + ". " + l.get(i)); }
}
