package protocols.agreement.messages.multipaxos;

import io.netty.buffer.ByteBuf;
import protocols.agreement.utils.Ballot;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;

public class AcceptOkMessage extends ProtoMessage {

    public static final short MSG_ID = 114;

    private final int instance;
    private final Ballot currentBallot;

    public AcceptOkMessage(int instance, Ballot currentBallot) {
        super(MSG_ID);
        this.instance = instance;
        this.currentBallot = currentBallot;
    }

    public int getInstance() {
        return instance;
    }

    public Ballot getCurrentBallot() {
        return currentBallot;
    }

    @Override
    public String toString() {
        return "AcceptOkMessage{" +
                "instance=" + instance +
                ", currentBallot=" + currentBallot +
                '}';
    }

    public static final ISerializer<AcceptOkMessage> serializer = new ISerializer<AcceptOkMessage>() {
        @Override
        public void serialize(AcceptOkMessage msg, ByteBuf out) {
            out.writeInt(msg.instance);
            Ballot.serialize(msg.currentBallot, out);
        }

        @Override
        public AcceptOkMessage deserialize(ByteBuf in) {
            int instance = in.readInt();
            Ballot currentBallot = Ballot.deserialize(in);
            return new AcceptOkMessage(instance, currentBallot);
        }
    };
}
