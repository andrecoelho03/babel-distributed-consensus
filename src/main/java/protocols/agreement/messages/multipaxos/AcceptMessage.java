package protocols.agreement.messages.multipaxos;

import io.netty.buffer.ByteBuf;
import org.apache.commons.codec.binary.Hex;
import protocols.agreement.utils.Ballot;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;

import java.util.UUID;

public class AcceptMessage extends ProtoMessage {

    public static final short MSG_ID = 113;

    private final int instance;
    private final Ballot ballot;
    private final UUID opId;
    private final byte[] operation;

    public AcceptMessage(int instance, Ballot ballot, UUID opId, byte[] operation) {
        super(MSG_ID);
        this.instance = instance;
        this.ballot = ballot;
        this.opId = opId;
        this.operation = operation;
    }

    public int getInstance() {
        return instance;
    }

    public Ballot getBallot() {
        return ballot;
    }

    public UUID getOpId() {
        return opId;
    }

    public byte[] getOperation() {
        return operation;
    }

    @Override
    public String toString() {
        return "AcceptMessage{" +
                "instance=" + instance +
                ", ballot=" + ballot +
                ", opId=" + opId +
                ", operation=" + Hex.encodeHexString(operation) +
                '}';
    }

    public static final ISerializer<AcceptMessage> serializer = new ISerializer<AcceptMessage>() {
        @Override
        public void serialize(AcceptMessage msg, ByteBuf out) {
            out.writeInt(msg.instance);
            Ballot.serialize(msg.ballot, out);
            out.writeLong(msg.opId.getMostSignificantBits());
            out.writeLong(msg.opId.getLeastSignificantBits());
            out.writeInt(msg.operation.length);
            out.writeBytes(msg.operation);
        }

        @Override
        public AcceptMessage deserialize(ByteBuf in) {
            int instance = in.readInt();
            Ballot ballot = Ballot.deserialize(in);
            UUID opId = new UUID(in.readLong(), in.readLong());
            byte[] operation = new byte[in.readInt()];
            in.readBytes(operation);
            return new AcceptMessage(instance, ballot, opId, operation);
        }
    };
}
