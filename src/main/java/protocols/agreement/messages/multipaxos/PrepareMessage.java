package protocols.agreement.messages.multipaxos;

import io.netty.buffer.ByteBuf;
import protocols.agreement.utils.Ballot;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;

public class PrepareMessage extends ProtoMessage {

    public static final short MSG_ID = 111;

    private final Ballot ballot;

    public PrepareMessage(Ballot ballot) {
        super(MSG_ID);
        this.ballot = ballot;
    }

    public Ballot getBallot() {
        return ballot;
    }

    @Override
    public String toString() {
        return "PrepareMessage{" +
                "ballot=" + ballot +
                '}';
    }

    public static final ISerializer<PrepareMessage> serializer = new ISerializer<PrepareMessage>() {
        @Override
        public void serialize(PrepareMessage msg, ByteBuf out) {
            Ballot.serialize(msg.ballot, out);
        }

        @Override
        public PrepareMessage deserialize(ByteBuf in) {
            return new PrepareMessage(Ballot.deserialize(in));
        }
    };
}
