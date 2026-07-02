package protocols.agreement.utils;

import io.netty.buffer.ByteBuf;

import java.util.Arrays;
import java.util.UUID;

public class AcceptedValue {

    private final int instance;
    private final Ballot acceptedBallot;
    private final UUID opId;
    private final byte[] operation;

    public AcceptedValue(int instance, Ballot acceptedBallot, UUID opId, byte[] operation) {
        this.instance = instance;
        this.acceptedBallot = acceptedBallot;
        this.opId = opId;
        this.operation = operation;
    }

    public int getInstance() {
        return instance;
    }

    public Ballot getAcceptedBallot() {
        return acceptedBallot;
    }

    public UUID getOpId() {
        return opId;
    }

    public byte[] getOperation() {
        return operation;
    }

    public static void serialize(AcceptedValue value, ByteBuf out) {
        out.writeInt(value.instance);
        Ballot.serialize(value.acceptedBallot, out);
        out.writeLong(value.opId.getMostSignificantBits());
        out.writeLong(value.opId.getLeastSignificantBits());
        out.writeInt(value.operation.length);
        out.writeBytes(value.operation);
    }

    public static AcceptedValue deserialize(ByteBuf in) {
        int instance = in.readInt();
        Ballot acceptedBallot = Ballot.deserialize(in);
        UUID opId = new UUID(in.readLong(), in.readLong());
        byte[] operation = new byte[in.readInt()];
        in.readBytes(operation);
        return new AcceptedValue(instance, acceptedBallot, opId, operation);
    }

    @Override
    public String toString() {
        return "AcceptedValue{" +
                "instance=" + instance +
                ", acceptedBallot=" + acceptedBallot +
                ", opId=" + opId +
                ", operationBytes=" + Arrays.toString(operation) +
                '}';
    }
}
