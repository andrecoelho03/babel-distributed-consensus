package protocols.statemachine.messages;

import io.netty.buffer.ByteBuf;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;
import pt.unl.fct.di.novasys.network.data.Host;

import java.net.InetAddress;
import java.net.UnknownHostException;

public class RemoveReplicaMessage extends ProtoMessage {

    public final static short MSG_ID = 205;

    private final Host replica;

    public RemoveReplicaMessage(Host replica) {
        super(MSG_ID);
        this.replica = replica;
    }

    public Host getReplica() {
        return replica;
    }

    public static ISerializer<RemoveReplicaMessage> serializer = new ISerializer<RemoveReplicaMessage>() {
        @Override
        public void serialize(RemoveReplicaMessage msg, ByteBuf out) {
            byte[] addr = msg.replica.getAddress().getAddress();
            out.writeInt(addr.length);
            out.writeBytes(addr);
            out.writeInt(msg.replica.getPort());
        }

        @Override
        public RemoveReplicaMessage deserialize(ByteBuf in) {
            byte[] addr = new byte[in.readInt()];
            in.readBytes(addr);
            int port = in.readInt();
            try {
                return new RemoveReplicaMessage(new Host(InetAddress.getByAddress(addr), port));
            } catch (UnknownHostException e) {
                throw new RuntimeException(e);
            }
        }
    };
}
