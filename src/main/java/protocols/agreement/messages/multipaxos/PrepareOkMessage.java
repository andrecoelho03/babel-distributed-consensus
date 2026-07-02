package protocols.agreement.messages.multipaxos;

import io.netty.buffer.ByteBuf;
import protocols.agreement.utils.AcceptedValue;
import protocols.agreement.utils.Ballot;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;

import java.util.ArrayList;
import java.util.List;

public class PrepareOkMessage extends ProtoMessage {

    public static final short MSG_ID = 112;

    private final Ballot currentBallot;
    private final List<AcceptedValue> acceptedValues;

    public PrepareOkMessage(Ballot currentBallot, List<AcceptedValue> acceptedValues) {
        super(MSG_ID);
        this.currentBallot = currentBallot;
        this.acceptedValues = List.copyOf(acceptedValues);
    }

    public Ballot getCurrentBallot() {
        return currentBallot;
    }

    public List<AcceptedValue> getAcceptedValues() {
        return acceptedValues;
    }

    @Override
    public String toString() {
        return "PrepareOkMessage{" +
                "currentBallot=" + currentBallot +
                ", acceptedValues.size=" + acceptedValues.size() +
                '}';
    }

    public static final ISerializer<PrepareOkMessage> serializer = new ISerializer<PrepareOkMessage>() {
        @Override
        public void serialize(PrepareOkMessage msg, ByteBuf out) {
            Ballot.serialize(msg.currentBallot, out);
            out.writeInt(msg.acceptedValues.size());
            for (AcceptedValue value : msg.acceptedValues) {
                AcceptedValue.serialize(value, out);
            }
        }

        @Override
        public PrepareOkMessage deserialize(ByteBuf in) {
            Ballot currentBallot = Ballot.deserialize(in);
            int size = in.readInt();
            List<AcceptedValue> acceptedValues = new ArrayList<>(size);
            for (int i = 0; i < size; i++) {
                acceptedValues.add(AcceptedValue.deserialize(in));
            }
            return new PrepareOkMessage(currentBallot, acceptedValues);
        }
    };
}
