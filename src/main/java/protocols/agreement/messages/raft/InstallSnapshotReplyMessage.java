package protocols.agreement.messages.raft;

import io.netty.buffer.ByteBuf;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;

public class InstallSnapshotReplyMessage extends ProtoMessage {

    public static final short MSG_ID = 136;

    private final int term;
    private final int lastIncludedIndex;
    private final int bytesStored;
    private final boolean done;

    public InstallSnapshotReplyMessage(int term, int lastIncludedIndex, int bytesStored, boolean done) {
        super(MSG_ID);
        this.term = term;
        this.lastIncludedIndex = lastIncludedIndex;
        this.bytesStored = bytesStored;
        this.done = done;
    }

    public int getTerm() {
        return term;
    }

    public int getLastIncludedIndex() {
        return lastIncludedIndex;
    }

    public int getBytesStored() {
        return bytesStored;
    }

    public boolean isDone() {
        return done;
    }

    @Override
    public String toString() {
        return "InstallSnapshotReplyMessage{" +
                "term=" + term +
                ", lastIncludedIndex=" + lastIncludedIndex +
                ", bytesStored=" + bytesStored +
                ", done=" + done +
                '}';
    }

    public static final ISerializer<InstallSnapshotReplyMessage> serializer =
            new ISerializer<InstallSnapshotReplyMessage>() {
                @Override
                public void serialize(InstallSnapshotReplyMessage msg, ByteBuf out) {
                    out.writeInt(msg.term);
                    out.writeInt(msg.lastIncludedIndex);
                    out.writeInt(msg.bytesStored);
                    out.writeBoolean(msg.done);
                }

                @Override
                public InstallSnapshotReplyMessage deserialize(ByteBuf in) {
                    return new InstallSnapshotReplyMessage(in.readInt(), in.readInt(), in.readInt(), in.readBoolean());
                }
            };
}
