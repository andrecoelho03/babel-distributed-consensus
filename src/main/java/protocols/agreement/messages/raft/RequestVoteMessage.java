package protocols.agreement.messages.raft;

import io.netty.buffer.ByteBuf;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;
import pt.unl.fct.di.novasys.network.data.Host;

import java.io.IOException;

public class RequestVoteMessage extends ProtoMessage {

    public static final short MSG_ID = 131;

    private final int term;
    private final Host candidateId;
    private final int lastLogIndex;
    private final int lastLogTerm;

    public RequestVoteMessage(int term, Host candidateId, int lastLogIndex, int lastLogTerm) {
        super(MSG_ID);
        this.term = term;
        this.candidateId = candidateId;
        this.lastLogIndex = lastLogIndex;
        this.lastLogTerm = lastLogTerm;
    }

    public int getTerm() {
        return term;
    }

    public Host getCandidateId() {
        return candidateId;
    }

    public int getLastLogIndex() {
        return lastLogIndex;
    }

    public int getLastLogTerm() {
        return lastLogTerm;
    }

    @Override
    public String toString() {
        return "RequestVoteMessage{" +
                "term=" + term +
                ", candidateId=" + candidateId +
                ", lastLogIndex=" + lastLogIndex +
                ", lastLogTerm=" + lastLogTerm +
                '}';
    }

    public static final ISerializer<RequestVoteMessage> serializer = new ISerializer<RequestVoteMessage>() {
        @Override
        public void serialize(RequestVoteMessage msg, ByteBuf out) {
            out.writeInt(msg.term);
            try {
                Host.serializer.serialize(msg.candidateId, out);
            } catch (IOException e) {
                throw new AssertionError("Failed to serialize RequestVote candidate.", e);
            }
            out.writeInt(msg.lastLogIndex);
            out.writeInt(msg.lastLogTerm);
        }

        @Override
        public RequestVoteMessage deserialize(ByteBuf in) {
            try {
                int term = in.readInt();
                Host candidateId = Host.serializer.deserialize(in);
                int lastLogIndex = in.readInt();
                int lastLogTerm = in.readInt();
                return new RequestVoteMessage(term, candidateId, lastLogIndex, lastLogTerm);
            } catch (IOException e) {
                throw new AssertionError("Failed to deserialize RequestVote candidate.", e);
            }
        }
    };
}
