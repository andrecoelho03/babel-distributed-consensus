package protocols.statemachine.messages;

import io.netty.buffer.ByteBuf;
import org.apache.commons.codec.binary.Hex;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;

import java.util.UUID;

public class ForwardedRequestMessage extends ProtoMessage {

    public static final short MSG_ID = 211;

    private final UUID opId;
    private final byte[] operation;

    public ForwardedRequestMessage(UUID opId, byte[] operation) {
        super(MSG_ID);
        this.opId = opId;
        this.operation = operation;
    }

    public UUID getOpId() {
        return opId;
    }

    public byte[] getOperation() {
        return operation;
    }

    @Override
    public String toString() {
        return "ForwardedRequestMessage{" +
                "opId=" + opId +
                ", operation=" + Hex.encodeHexString(operation) +
                '}';
    }

    public static final ISerializer<ForwardedRequestMessage> serializer = new ISerializer<ForwardedRequestMessage>() {
        @Override
        public void serialize(ForwardedRequestMessage msg, ByteBuf out) {
            out.writeLong(msg.opId.getMostSignificantBits());
            out.writeLong(msg.opId.getLeastSignificantBits());
            out.writeInt(msg.operation.length);
            out.writeBytes(msg.operation);
        }

        @Override
        public ForwardedRequestMessage deserialize(ByteBuf in) {
            UUID opId = new UUID(in.readLong(), in.readLong());
            byte[] operation = new byte[in.readInt()];
            in.readBytes(operation);
            return new ForwardedRequestMessage(opId, operation);
        }
    };
}
