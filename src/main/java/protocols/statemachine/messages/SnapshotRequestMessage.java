package protocols.statemachine.messages;

import io.netty.buffer.ByteBuf;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;

public class SnapshotRequestMessage extends ProtoMessage {

    public final static short MSG_ID = 202;

    public SnapshotRequestMessage() {
        super(MSG_ID);
    }

    public static ISerializer<SnapshotRequestMessage> serializer = new ISerializer<SnapshotRequestMessage>() {
        @Override
        public void serialize(SnapshotRequestMessage msg, ByteBuf out) {}

        @Override
        public SnapshotRequestMessage deserialize(ByteBuf in) {
            return new SnapshotRequestMessage();
        }
    };
    
}
