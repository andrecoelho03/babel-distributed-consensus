package protocols.statemachine.messages;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

import io.netty.buffer.ByteBuf;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.ISerializer;
import pt.unl.fct.di.novasys.network.data.Host;

public class SnapshotReplyMessage extends ProtoMessage {

    public final static short MSG_ID = 203;

    private final int instance;
    private final byte[] state;
    private final List<Host> membership;

    public SnapshotReplyMessage(int instance, byte[] state, List<Host> membership) {
        super(MSG_ID);
        this.instance = instance;
        this.state = state;
        this.membership = membership;
    }

    public int getInstance() {
        return instance;
    }

    public byte[] getState() {
        return state;
    }

    public List<Host> getMembership() {
        return membership;
    }

    public static ISerializer<SnapshotReplyMessage> serializer = new ISerializer<SnapshotReplyMessage>() {
        @Override
        public void serialize(SnapshotReplyMessage msg, ByteBuf out) {
            out.writeInt(msg.instance);
            out.writeInt(msg.state.length);
            out.writeBytes(msg.state);
            out.writeInt(msg.membership.size());
            for (Host h : msg.membership) {
                byte[] addr = h.getAddress().getAddress();
                out.writeInt(addr.length);
                out.writeBytes(addr);
                out.writeInt(h.getPort());
            }
        }

        @Override
        public SnapshotReplyMessage deserialize(ByteBuf in) {
            int instance = in.readInt();
            byte[] state = new byte[in.readInt()];
            in.readBytes(state);
            int size = in.readInt();
            List<Host> membership = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                byte[] addr = new byte[in.readInt()];
                in.readBytes(addr);
                int port = in.readInt();
                try {
                    membership.add(new Host(InetAddress.getByAddress(addr), port));
                } catch (UnknownHostException e) {
                    throw new RuntimeException(e);
                }
            }
            return new SnapshotReplyMessage(instance, state, membership);
        }
    };
    
}
