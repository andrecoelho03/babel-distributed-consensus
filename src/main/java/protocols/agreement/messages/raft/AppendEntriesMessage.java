package protocols.agreement.messages.raft;

import io.netty.buffer.ByteBuf;
import protocols.agreement.utils.raft.RaftLogEntry;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;
import pt.unl.fct.di.novasys.network.data.Host;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class AppendEntriesMessage extends ProtoMessage {

    public static final short MSG_ID = 133;

    private final int term;
    private final Host leaderId;
    private final int prevLogIndex;
    private final int prevLogTerm;
    private final List<RaftLogEntry> entries;
    private final int leaderCommit;

    public AppendEntriesMessage(int term, Host leaderId, int prevLogIndex, int prevLogTerm,
                                List<RaftLogEntry> entries, int leaderCommit) {
        super(MSG_ID);
        this.term = term;
        this.leaderId = leaderId;
        this.prevLogIndex = prevLogIndex;
        this.prevLogTerm = prevLogTerm;
        this.entries = List.copyOf(entries);
        this.leaderCommit = leaderCommit;
    }

    public int getTerm() {
        return term;
    }

    public Host getLeaderId() {
        return leaderId;
    }

    public int getPrevLogIndex() {
        return prevLogIndex;
    }

    public int getPrevLogTerm() {
        return prevLogTerm;
    }

    public List<RaftLogEntry> getEntries() {
        return entries;
    }

    public int getLeaderCommit() {
        return leaderCommit;
    }

    @Override
    public String toString() {
        return "AppendEntriesMessage{" +
                "term=" + term +
                ", leaderId=" + leaderId +
                ", prevLogIndex=" + prevLogIndex +
                ", prevLogTerm=" + prevLogTerm +
                ", entries.size=" + entries.size() +
                ", leaderCommit=" + leaderCommit +
                '}';
    }

    public static final ISerializer<AppendEntriesMessage> serializer = new ISerializer<AppendEntriesMessage>() {
        @Override
        public void serialize(AppendEntriesMessage msg, ByteBuf out) {
            out.writeInt(msg.term);
            try {
                Host.serializer.serialize(msg.leaderId, out);
            } catch (IOException e) {
                throw new AssertionError("Failed to serialize AppendEntries leader.", e);
            }
            out.writeInt(msg.prevLogIndex);
            out.writeInt(msg.prevLogTerm);
            out.writeInt(msg.entries.size());
            for (RaftLogEntry entry : msg.entries) {
                RaftLogEntry.serialize(entry, out);
            }
            out.writeInt(msg.leaderCommit);
        }

        @Override
        public AppendEntriesMessage deserialize(ByteBuf in) {
            try {
                int term = in.readInt();
                Host leaderId = Host.serializer.deserialize(in);
                int prevLogIndex = in.readInt();
                int prevLogTerm = in.readInt();
                int entryCount = in.readInt();
                List<RaftLogEntry> entries = new ArrayList<>(entryCount);
                for (int i = 0; i < entryCount; i++) {
                    entries.add(RaftLogEntry.deserialize(in));
                }
                int leaderCommit = in.readInt();
                return new AppendEntriesMessage(term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit);
            } catch (IOException e) {
                throw new AssertionError("Failed to deserialize AppendEntries leader.", e);
            }
        }
    };
}
