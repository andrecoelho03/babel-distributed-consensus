package protocols.agreement.messages.raft;

import io.netty.buffer.ByteBuf;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;
import pt.unl.fct.di.novasys.network.data.Host;

import java.io.IOException;

public class InstallSnapshotMessage extends ProtoMessage {

    public static final short MSG_ID = 135;

    private final int term;
    private final Host leaderId;
    private final int lastIncludedIndex;
    private final int lastIncludedTerm;
    private final int offset;
    private final byte[] data;
    private final boolean done;

    public InstallSnapshotMessage(int term, Host leaderId, int lastIncludedIndex, int lastIncludedTerm,
                                  int offset, byte[] data, boolean done) {
        super(MSG_ID);
        this.term = term;
        this.leaderId = leaderId;
        this.lastIncludedIndex = lastIncludedIndex;
        this.lastIncludedTerm = lastIncludedTerm;
        this.offset = offset;
        this.data = data;
        this.done = done;
    }

    public int getTerm() {
        return term;
    }

    public Host getLeaderId() {
        return leaderId;
    }

    public int getLastIncludedIndex() {
        return lastIncludedIndex;
    }

    public int getLastIncludedTerm() {
        return lastIncludedTerm;
    }

    public int getOffset() {
        return offset;
    }

    public byte[] getData() {
        return data;
    }

    public boolean isDone() {
        return done;
    }

    @Override
    public String toString() {
        return "InstallSnapshotMessage{" +
                "term=" + term +
                ", leaderId=" + leaderId +
                ", lastIncludedIndex=" + lastIncludedIndex +
                ", lastIncludedTerm=" + lastIncludedTerm +
                ", offset=" + offset +
                ", data.length=" + data.length +
                ", done=" + done +
                '}';
    }

    public static final ISerializer<InstallSnapshotMessage> serializer = new ISerializer<InstallSnapshotMessage>() {
        @Override
        public void serialize(InstallSnapshotMessage msg, ByteBuf out) {
            out.writeInt(msg.term);
            try {
                Host.serializer.serialize(msg.leaderId, out);
            } catch (IOException e) {
                throw new AssertionError("Failed to serialize InstallSnapshot leader.", e);
            }
            out.writeInt(msg.lastIncludedIndex);
            out.writeInt(msg.lastIncludedTerm);
            out.writeInt(msg.offset);
            out.writeInt(msg.data.length);
            out.writeBytes(msg.data);
            out.writeBoolean(msg.done);
        }

        @Override
        public InstallSnapshotMessage deserialize(ByteBuf in) {
            try {
                int term = in.readInt();
                Host leaderId = Host.serializer.deserialize(in);
                int lastIncludedIndex = in.readInt();
                int lastIncludedTerm = in.readInt();
                int offset = in.readInt();
                byte[] data = new byte[in.readInt()];
                in.readBytes(data);
                boolean done = in.readBoolean();
                return new InstallSnapshotMessage(term, leaderId, lastIncludedIndex, lastIncludedTerm,
                        offset, data, done);
            } catch (IOException e) {
                throw new AssertionError("Failed to deserialize InstallSnapshot leader.", e);
            }
        }
    };
}
