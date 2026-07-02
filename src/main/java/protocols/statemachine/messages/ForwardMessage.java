package protocols.statemachine.messages;

import io.netty.buffer.ByteBuf;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;
import java.util.UUID;

public class ForwardMessage extends ProtoMessage {

    public final static short MSG_ID = 201;

    private final UUID opId;
    private final byte[] operation;

    public ForwardMessage(UUID opId, byte[] operation) {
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
        return "ForwardMessage{" +
                "opId=" + opId +
                ", operation.length=" + operation.length +
                '}';
    }

    public static ISerializer<ForwardMessage> serializer = new ISerializer<ForwardMessage>() {
        @Override
        public void serialize(ForwardMessage msg, ByteBuf out) {
            out.writeLong(msg.opId.getMostSignificantBits());
            out.writeLong(msg.opId.getLeastSignificantBits());
            out.writeInt(msg.operation.length);
            out.writeBytes(msg.operation);
        }

        @Override
        public ForwardMessage deserialize(ByteBuf in) {
            long highBytes = in.readLong();
            long lowBytes = in.readLong();
            UUID opId = new UUID(highBytes, lowBytes);
            byte[] operation = new byte[in.readInt()];
            in.readBytes(operation);
            return new ForwardMessage(opId, operation);
        }
    };
}
