package protocols.agreement.utils.raft;

import io.netty.buffer.ByteBuf;
import org.apache.commons.codec.binary.Hex;

import java.util.UUID;

public class RaftLogEntry {

    private final int index;
    private final int term;
    private final UUID opId;
    private final byte[] operation;

    public RaftLogEntry(int index, int term, UUID opId, byte[] operation) {
        this.index = index;
        this.term = term;
        this.opId = opId;
        this.operation = operation;
    }

    public int getIndex() {
        return index;
    }

    public int getTerm() {
        return term;
    }

    public UUID getOpId() {
        return opId;
    }

    public byte[] getOperation() {
        return operation;
    }

    public static void serialize(RaftLogEntry entry, ByteBuf out) {
        out.writeInt(entry.index);
        out.writeInt(entry.term);
        out.writeLong(entry.opId.getMostSignificantBits());
        out.writeLong(entry.opId.getLeastSignificantBits());
        out.writeInt(entry.operation.length);
        out.writeBytes(entry.operation);
    }

    public static RaftLogEntry deserialize(ByteBuf in) {
        int index = in.readInt();
        int term = in.readInt();
        UUID opId = new UUID(in.readLong(), in.readLong());
        byte[] operation = new byte[in.readInt()];
        in.readBytes(operation);
        return new RaftLogEntry(index, term, opId, operation);
    }

    @Override
    public String toString() {
        return "RaftLogEntry{" +
                "index=" + index +
                ", term=" + term +
                ", opId=" + opId +
                ", operation=" + Hex.encodeHexString(operation) +
                '}';
    }
}
