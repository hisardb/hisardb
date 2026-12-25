package org.apache.ratis.server.impl;
import java.util.*;
import org.apache.ratis.proto.RaftProtos.*;
import org.apache.ratis.protocol.*;
import org.apache.ratis.server.*;
import org.apache.ratis.server.protocol.TermIndex;
public final class Peek {
    /** What LogAppenderDaemon does when the appender's thread ends with an exception. */
    public static void restartAppender(RaftServer.Division d, String to) {
        var leader = ((RaftServerImpl) d).getRole().getLeaderState().orElseThrow();
        leader.getLogAppenders().filter(a -> a.getFollowerId().toString().equals(to)).findAny().ifPresent(leader::restart);
    }
    public static String appenders(RaftServer.Division d) {
        return ((RaftServerImpl) d).getRole().getLeaderState().map(l -> l.getLogAppenders().map(a -> a.getFollower().toString()).toList().toString()).orElse("-");
    }
    public static AppendEntriesReplyProto append(RaftServer.Division to, String leader, long term, List<LogEntryProto> entries, TermIndex previous, long commit, long call) throws Exception {
        return ((RaftServerImpl) to).appendEntriesAsync(ServerProtoUtils.toAppendEntriesRequestProto(
            RaftGroupMemberId.valueOf(RaftPeerId.valueOf(leader), to.getGroup().getGroupId()), to.getId(), term, entries, commit, false, previous, List.of(), call)).join();
    }
    public static LogEntryProto conf(List<RaftPeer> now, List<RaftPeer> old, long term, long index) {
        var b = RaftConfigurationImpl.newBuilder().setConf(new PeerConfiguration(now)).setLogEntryIndex(index);
        if (old != null) b.setOldConf(new PeerConfiguration(old));
        return org.apache.ratis.server.raftlog.LogProtoUtils.toLogEntryProto(b.build(), term, index);
    }
}
