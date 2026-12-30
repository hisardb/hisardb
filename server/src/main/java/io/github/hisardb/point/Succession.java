package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.KeyspaceMap;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;

/**
 * The step of a range from one Raft group to the next (ADR 0014 decision 2): the group that ends and the one that goes on
 * in its place. {@link Membership#refusal} says whether a group may take it. Here only the form is checked.
 *
 * @param number of the successor; the first group of a range has the number 1
 * @param voters of the successor
 */
record Succession(UUID rangeId, UUID ended, UUID successor, long number, List<Voter> voters, String preferredLeader) {
    private static final int VERSION = 1;

    private static final Pattern ADDRESS = Pattern.compile("[A-Za-z0-9.:_\\[\\]-]{1,249}:[0-9]{1,5}");

    /**
     * A voter is its node and the ID that it drew there (ADR 0014 decision 3).
     *
     * @param address of the node's peer endpoint, which is the ID of the node again unless all nodes are on one host. All voters of a group must have the same addresses, so they come with the
     *     step and not from what each node was told.
     */
    record Voter(String node, ByteString id, String address) {
        Voter {
            if (!NodePlaces.address(node).equals(address)) {
                if (address == null || !ADDRESS.matcher(address).matches()) {
                    throw new IllegalArgumentException("A voter needs the address of its node, not '" + address + "'");
                }
                int port = Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
                if (port < 1 || port > 65_535) {
                    throw new IllegalArgumentException("No node can listen on the port of '" + address + "'");
                }
            }
            if (!KeyspaceMap.isNodeId(node) || id == null || id.size() != VoterId.BYTES) {
                throw new IllegalArgumentException("A voter needs a node ID and " + VoterId.BYTES + " bytes of its own");
            }
        }
    }

    Succession {
        Objects.requireNonNull(rangeId, "rangeId");
        Objects.requireNonNull(ended, "ended");
        Objects.requireNonNull(successor, "successor");
        voters = List.copyOf(voters);
        if (number < 2 || voters.size() != KeyspaceMap.VOTERS_PER_GROUP || !KeyspaceMap.isNodeId(preferredLeader)) {
            throw new IllegalArgumentException("A successor needs a number above 1, " + KeyspaceMap.VOTERS_PER_GROUP
                    + " voters and a preferred leader");
        }
    }

    /** The Raft group that goes on. */
    RaftGroup group() {
        return RaftGroup.valueOf(RaftGroupId.valueOf(successor), voters.stream().map(voter -> RaftPeer.newBuilder()
                .setId(voter.node()).setAddress(voter.address()).build()).toList());
    }

    /** What the voters of the group that goes on hold about it. */
    Membership membership() {
        return new Membership(rangeId, successor, number,
                voters.stream().collect(Collectors.toMap(Voter::node, Voter::id)));
    }

    ByteString encode() {
        var bytes = ByteString.newOutput();
        try (var out = new DataOutputStream(bytes)) {
            out.writeByte(VERSION);
            write(out, rangeId);
            write(out, ended);
            write(out, successor);
            out.writeLong(number);
            for (Voter voter : voters) {
                write(out, voter.node());
                voter.id().writeTo(out);
                write(out, voter.address());
            }
            write(out, preferredLeader);
        } catch (IOException impossible) {
            throw new UncheckedIOException(impossible);
        }
        return bytes.toByteString();
    }

    static Succession decode(ByteString bytes) {
        try (var in = new DataInputStream(bytes.newInput())) {
            int version = in.readUnsignedByte();
            if (version != VERSION) {
                throw new IllegalArgumentException("Unsupported succession version " + version);
            }
            var range = readId(in);
            var ended = readId(in);
            var successor = readId(in);
            long number = in.readLong();
            var voters = new Voter[KeyspaceMap.VOTERS_PER_GROUP];
            for (int i = 0; i < voters.length; i++) {
                var node = readText(in);
                byte[] id = new byte[VoterId.BYTES];
                in.readFully(id);
                voters[i] = new Voter(node, ByteString.copyFrom(id), readText(in));
            }
            var preferred = readText(in);
            if (in.read() != -1) {
                throw new IllegalArgumentException("Trailing bytes in a succession");
            }
            return new Succession(range, ended, successor, number, List.of(voters), preferred);
        } catch (IOException truncated) {
            throw new IllegalArgumentException("Malformed succession", truncated);
        }
    }

    private static void write(DataOutputStream out, UUID id) throws IOException {
        out.writeLong(id.getMostSignificantBits());
        out.writeLong(id.getLeastSignificantBits());
    }

    private static UUID readId(DataInputStream in) throws IOException {
        return new UUID(in.readLong(), in.readLong());
    }

    /** A node ID has at most 63 ASCII characters and an address at most 255. */
    private static void write(DataOutputStream out, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.US_ASCII);
        out.writeByte(bytes.length);
        out.write(bytes);
    }

    private static String readText(DataInputStream in) throws IOException {
        byte[] text = new byte[in.readUnsignedByte()];
        in.readFully(text);
        return new String(text, StandardCharsets.US_ASCII);
    }
}
