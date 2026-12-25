import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.apache.ratis.client.*;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.proto.RaftProtos.*;
import org.apache.ratis.protocol.*;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.server.*;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.util.*;

/**
 * Research harness for M2B-01, Ratis only: what goes wrong while a group changes its voters with setConfiguration.
 * Modes: A two leaders after a leader change in the joint step; B, BR1, BR2, BR12 the leader is lost in the joint step (and
 * c1, c2 or both restart); C a resent batch; D an appender that ends during the catch-up. Written by the independent
 * review. Arguments: DIR MODE ROUNDS. See docs/research/2026-12-25-membership-change.md.
 */
public final class JointProbe {
    static final class Sm extends BaseStateMachine {
        final List<String> applied = Collections.synchronizedList(new ArrayList<>());
        volatile boolean told;
        @Override public CompletableFuture<Message> applyTransaction(TransactionContext t) {
            var e = t.getLogEntry();
            updateLastAppliedTermIndex(e.getTerm(), e.getIndex());
            applied.add(e.getStateMachineLogEntry().getLogData().toStringUtf8());
            return CompletableFuture.completedFuture(Message.valueOf("ok"));
        }
        @Override public void notifyServerShutdown(RoleInfoProto role, boolean all) { told = true; }
    }
    record Node(RaftServer server, Sm sm) {}
    static final RaftGroupId GROUP = RaftGroupId.valueOf(new UUID(7, 7));
    static final Set<String> cut = ConcurrentHashMap.newKeySet();       // "from>to", every call
    static final Set<String> cutAppend = ConcurrentHashMap.newKeySet(); // appends only
    static volatile Object onJoint, onFinal;                             // set of ids that must not receive it
    static int port;

    static String id(Object o) { return o == null ? "?" : o.toString(); }

    static void install() {
        CodeInjectionForTesting.put("RaftServerImpl.requestVote", (local, remote, args) -> {
            if (cut.contains(id(remote) + ">" + id(local))) throw new IllegalStateException("cut");
            return true;
        });
        CodeInjectionForTesting.put("RaftServerImpl.appendEntries", (local, remote, args) -> {
            String way = id(remote) + ">" + id(local);
            if (cut.contains(way) || cutAppend.contains(way)) throw new IllegalStateException("cut");
            for (Object a : args) if (a instanceof AppendEntriesRequestProto r) for (var e : r.getEntriesList())
                if (e.hasConfigurationEntry()) {
                    boolean joint = e.getConfigurationEntry().getOldPeersCount() > 0;
                    boolean names2 = e.getConfigurationEntry().getPeersList().stream().anyMatch(p -> p.getId().toStringUtf8().equals("c2"));
                    if (joint && onJoint instanceof Set<?> s && s.contains(id(local))) { cut.add(way); throw new IllegalStateException("joint held"); }
                    if (!joint && names2 && onFinal instanceof Set<?> s && s.contains(id(local))) { cut.add(way); throw new IllegalStateException("final held"); }
                }
            return true;
        });
    }
    static RaftProperties properties(Path d, int port) {
        var p = new RaftProperties();
        GrpcConfigKeys.Server.setPort(p, port);
        RaftServerConfigKeys.setStorageDir(p, List.of(d.toFile()));
        RaftServerConfigKeys.Rpc.setTimeoutMin(p, TimeDuration.valueOf(300, TimeUnit.MILLISECONDS));
        RaftServerConfigKeys.Rpc.setTimeoutMax(p, TimeDuration.valueOf(600, TimeUnit.MILLISECONDS));
        RaftServerConfigKeys.Log.setPreallocatedSize(p, SizeInBytes.valueOf("64KB"));
        return p;
    }
    static Node start(Path root, RaftPeer peer, List<RaftPeer> stored, boolean fresh) throws Exception {
        if (fresh) {
            Path raft = Files.createDirectories(root.resolve(peer.getId().toString()).resolve(GROUP.getUuid().toString()));
            Path current = Files.createDirectory(raft.resolve("current"));
            org.apache.ratis.server.raftlog.segmented.LogMark.create(raft);
            Files.write(current.resolve("raft-meta.conf"), LogEntryProto.newBuilder().setConfigurationEntry(
                RaftConfigurationProto.newBuilder().addAllPeers(stored.stream().map(RaftPeer::getRaftPeerProto).toList())).build().toByteArray());
            Files.writeString(current.resolve("raft-meta"), "term=0\nvotedFor=\n");
        }
        var with = new ArrayList<>(stored);
        if (stored.stream().noneMatch(p -> p.getId().equals(peer.getId()))) with.add(peer);
        var sm = new Sm();
        var server = RaftServer.newBuilder().setServerId(peer.getId()).setStateMachine(sm).setGroup(RaftGroup.valueOf(GROUP, with))
            .setProperties(properties(root.resolve(peer.getId().toString()), Integer.parseInt(peer.getAddress().split(":")[1])))
            .setOption(RaftStorage.StartupOption.RECOVER).build();
        server.start();
        return new Node(server, sm);
    }
    static String write(RaftPeer to, String text) {
        var p = new RaftProperties();
        RaftClientConfigKeys.Rpc.setRequestTimeout(p, TimeDuration.valueOf(1, TimeUnit.SECONDS));
        try (var c = RaftClient.newBuilder().setProperties(p).setRaftGroup(RaftGroup.valueOf(GROUP, to)).setLeaderId(to.getId())
                .setRetryPolicy(RetryPolicies.noRetry()).build()) {
            var r = c.io().send(Message.valueOf(text));
            return r.isSuccess() ? "ACK" : String.valueOf(r.getException().getClass().getSimpleName());
        } catch (Exception e) { return e.getClass().getSimpleName(); }
    }
    static String state(Node n) {
        try {
            var d = n.server().getDivision(GROUP);
            return d.getInfo().getLifeCycleState() + "/" + d.getInfo().getCurrentRole() + "/t" + d.getInfo().getCurrentTerm() + "/ci" + d.getRaftLog().getLastCommittedIndex()
                + "/last" + d.getRaftLog().getLastEntryTermIndex() + "/conf " + ids(d.getRaftConf().getCurrentPeers()) + (d.getRaftConf().getPreviousPeers().isEmpty() ? "" : " old " + ids(d.getRaftConf().getPreviousPeers()));
        } catch (Exception e) { return "closed " + e.getMessage(); }
    }
    static List<String> ids(Collection<RaftPeer> ps) { return ps.stream().map(x -> x.getId().toString()).sorted().toList(); }
    static boolean leader(Node n) { try { return n.server().getDivision(GROUP).getInfo().isLeader() && n.server().getDivision(GROUP).getInfo().isLeaderReady(); } catch (Exception e) { return false; } }
    static boolean await(BooleanSupplierX c, long ms) throws Exception {
        long until = System.nanoTime() + ms * 1_000_000;
        while (!c.get()) { if (System.nanoTime() > until) return false; Thread.sleep(10); }
        return true;
    }
    interface BooleanSupplierX { boolean get() throws Exception; }
    static void both(Set<String> s, String a, String b, boolean on) {
        for (String w : List.of(a + ">" + b, b + ">" + a)) if (on) s.add(w); else s.remove(w);
    }

    public static void main(String[] args) throws Exception {
        install();
        port = 24_000 + new Random().nextInt(3000);
        int rounds = Integer.parseInt(args[2]);
        for (int i = 0; i < rounds; i++) {
            cut.clear(); cutAppend.clear(); onJoint = null; onFinal = null;
            Path root = Files.createDirectories(Path.of(args[0]).resolve(args[1] + "-" + System.nanoTime()));
            Map<String, RaftPeer> peers = new LinkedHashMap<>();
            // As a move keeps nothing special: a has the higher priority so that it leads first.
            for (String id : List.of("a", "b", "c1", "c2")) peers.put(id, RaftPeer.newBuilder().setId(id).setAddress("127.0.0.1:" + port++).build());
            var old = List.of(peers.get("a"), peers.get("b"), peers.get("c1"));
            var next = List.of(peers.get("a"), peers.get("b"), peers.get("c2"));
            Map<String, Node> n = new TreeMap<>();
            for (var p : old) n.put(p.getId().toString(), start(root, p, old, true));
            n.put("c2", start(root, peers.get("c2"), old, true));
            // Wait until a leads: hand over by cutting others is not needed, restart the round otherwise.
            await(() -> n.values().stream().anyMatch(JointProbe::leader), 10_000);
            if (!leader(n.get("a"))) { for (var x : n.values()) x.server().close(); i--; continue; }
            for (int k = 0; k < 5; k++) write(peers.get("a"), "before-" + k);
            if (args[1].equals("A")) modeA(peers, n, old, next); else if (args[1].equals("C")) modeC(peers, n, old, next); else if (args[1].equals("D")) modeD(peers, n, old, next); else modeB(root, peers, n, old, next, args[1]);
            for (var x : n.values()) x.server().close();
        }
        System.exit(0);
    }
    static CompletableFuture<String> change(Map<String, RaftPeer> peers, List<RaftPeer> old, List<RaftPeer> next) {
        return CompletableFuture.supplyAsync(() -> {
            var p = new RaftProperties();
            RaftClientConfigKeys.Rpc.setRequestTimeout(p, TimeDuration.valueOf(3, TimeUnit.SECONDS));
            try (var c = RaftClient.newBuilder().setProperties(p).setRaftGroup(RaftGroup.valueOf(GROUP, peers.get("a"))).setLeaderId(peers.get("a").getId()).setRetryPolicy(RetryPolicies.noRetry()).build()) {
                var r = c.admin().setConfiguration(SetConfigurationRequest.Arguments.newBuilder().setServersInNewConf(next).setServersInCurrentConf(old)
                    .setMode(SetConfigurationRequest.Mode.COMPARE_AND_SET).build());
                return r.isSuccess() ? "changed" : String.valueOf(r.getException());
            } catch (Exception e) { return e.toString(); }
        });
    }
    static void print(String when, Map<String, Node> n) { System.out.println("-- " + when); n.forEach((k, v) -> System.out.println("   " + k + " " + state(v))); }

    /** a: leader; c1 is replaced by c2 and is healthy (or thought lost). */
    static void modeA(Map<String, RaftPeer> peers, Map<String, Node> n, List<RaftPeer> old, List<RaftPeer> next) throws Exception {
        // 1. c1 is unreachable from now on (as a node that is thought lost). Its disk is good.
        for (String o : List.of("a", "b", "c2")) both(cut, "c1", o, true);
        // 2. The joint entry reaches c2, not b. No append reaches b after it.
        onJoint = Set.of("b", "c1");
        var answer = change(peers, old, next);
        await(() -> cut.contains("a>b"), 5_000);
        print("the joint entry is in the logs of a and c2 only", n);
        // 3. b answers votes again, but no append reaches it (it stops right after its vote).
        cut.remove("a>b"); cutAppend.add("a>b");
        both(cut, "b", "c2", true);
        cut.add("b>a"); // b does not stand itself in time
        long term = n.get("a").server().getDivision(GROUP).getInfo().getCurrentTerm();
        boolean again = await(() -> leader(n.get("a")) && n.get("a").server().getDivision(GROUP).getInfo().getCurrentTerm() > term, 15_000);
        cut.add("a>b");
        System.out.println("a leads in a new term: " + again);
        int acks = 0; for (int k = 0; k < 5; k++) if (write(peers.get("a"), "new-side-" + k).equals("ACK")) acks++;
        System.out.println("acknowledged by a with c2: " + acks);
        print("after writes at a", n);
        // 4. c1 is back and reaches b.
        both(cut, "c1", "b", false);
        boolean second = await(() -> leader(n.get("b")) || leader(n.get("c1")), 10_000);
        String other = leader(n.get("b")) ? "b" : "c1";
        int acks2 = 0; for (int k = 0; k < 5; k++) if (write(peers.get(other), "old-side-" + k).equals("ACK")) acks2++;
        int more = 0; for (int k = 0; k < 5; k++) if (write(peers.get("a"), "new-side-later-" + k).equals("ACK")) more++;
        System.out.println("second leader " + second + " (" + other + "), it acknowledged " + acks2 + "; a acknowledged at the same time " + more);
        print("two groups", n);
        // 5. The network heals.
        onJoint = null; cut.clear(); cutAppend.clear();
        Thread.sleep(6_000);
        print("healed", n);
        n.forEach((k, v) -> System.out.println("   " + k + " applied " + v.sm().applied));
        System.out.println("answer to the change: " + answer.getNow("none"));
    }

    /** The joint entry is everywhere, a is lost for good before the final entry left it. BR1/BR2/BR12: c1, c2 or both restart. */
    static void modeB(Path root, Map<String, RaftPeer> peers, Map<String, Node> n, List<RaftPeer> old, List<RaftPeer> next, String mode) throws Exception {
        onFinal = Set.of("b", "c1", "c2");
        var answer = change(peers, old, next);
        // a has the final entry or is about to write it; everybody else holds the joint one.
        await(() -> n.values().stream().allMatch(x -> { try { return !x.server().getDivision(GROUP).getRaftConf().getPreviousPeers().isEmpty() || leader(x); } catch (Exception e) { return false; } }), 5_000);
        n.remove("a").server().close();
        onFinal = null; cut.clear();
        for (String id : List.of("c1", "c2")) if (mode.contains(id.substring(1)) && mode.startsWith("BR")) {
            n.get(id).server().close();
            n.put(id, start(root, peers.get(id), old, false));
        }
        long t0 = System.nanoTime();
        boolean ok = await(() -> n.values().stream().anyMatch(JointProbe::leader), 12_000);
        System.out.println("RESULT " + mode + " leader without a: " + ok + " after " + (System.nanoTime() - t0) / 1_000_000 + " ms");
        n.forEach((k, v) -> System.out.println("   " + k + " " + state(v) + (v.sm().told ? " told to shut down" : "")));
    }

    /** b holds [x, y, joint]. The leader sends [x] again, as after a broken connection with another batch size. */
    static void modeC(Map<String, RaftPeer> peers, Map<String, Node> n, List<RaftPeer> old, List<RaftPeer> next) throws Exception {
        n.remove("a").server().close(); n.remove("c1").server().close();
        var b = n.get("b").server().getDivision(GROUP);
        var last = b.getRaftLog().getLastEntryTermIndex();
        long term = b.getInfo().getCurrentTerm() + 1, i = last.getIndex();
        var x = LogEntryProto.newBuilder().setTerm(term).setIndex(i + 1).setMetadataEntry(MetadataProto.newBuilder().setCommitIndex(0)).build();
        var y = x.toBuilder().setIndex(i + 2).build();
        var j = org.apache.ratis.server.impl.Peek.conf(next, old, term, i + 3);
        long commit = b.getRaftLog().getLastCommittedIndex();
        System.out.println(org.apache.ratis.server.impl.Peek.append(b, "a", term, List.of(x, y, j), last, commit, 1).getResult());
        System.out.println("after [x, y, joint]: " + state(n.get("b")));
        System.out.println(org.apache.ratis.server.impl.Peek.append(b, "a", term, List.of(x), last, commit, 2).getResult());
        System.out.println("after [x] again:     " + state(n.get("b")) + ", entry " + (i + 3) + " in the log is joint: "
            + (b.getRaftLog().get(i + 3).getConfigurationEntry().getOldPeersCount() > 0));
    }
    /** c2 receives nothing; its appender ends with an exception during the catch-up. */
    static void modeD(Map<String, RaftPeer> peers, Map<String, Node> n, List<RaftPeer> old, List<RaftPeer> next) throws Exception {
        cut.add("a>c2");
        var answer = change(peers, old, next);
        Thread.sleep(300);
        var a = n.get("a").server().getDivision(GROUP);
        System.out.println("before: " + state(n.get("a")) + " " + org.apache.ratis.server.impl.Peek.appenders(a));
        org.apache.ratis.server.impl.Peek.restartAppender(a, "c2");
        Thread.sleep(2_500);
        print("after the appender of c2 ended with an exception", n);
        System.out.println("   appenders " + org.apache.ratis.server.impl.Peek.appenders(a) + "; answer to the change: " + answer.getNow("none"));
        cut.clear();
        Thread.sleep(3_000);
        print("c2 can be reached again", n);
    }
}
