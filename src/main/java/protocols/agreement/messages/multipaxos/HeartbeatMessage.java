package protocols.agreement.messages.multipaxos;

import io.netty.buffer.ByteBuf;
import protocols.agreement.utils.Ballot;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;

public class HeartbeatMessage extends ProtoMessage {

    public static final short MSG_ID = 116;

    private final Ballot ballot;

    public HeartbeatMessage(Ballot ballot) {
        super(MSG_ID);
        this.ballot = ballot;
    }

    public Ballot getBallot() {
        return ballot;
    }

    @Override
    public String toString() {
        return "HeartbeatMessage{" +
                "ballot=" + ballot +
                '}';
    }

    public static final ISerializer<HeartbeatMessage> serializer = new ISerializer<HeartbeatMessage>() {
        @Override
        public void serialize(HeartbeatMessage msg, ByteBuf out) {
            Ballot.serialize(msg.ballot, out);
        }

        @Override
        public HeartbeatMessage deserialize(ByteBuf in) {
            return new HeartbeatMessage(Ballot.deserialize(in));
        }
    };
}
