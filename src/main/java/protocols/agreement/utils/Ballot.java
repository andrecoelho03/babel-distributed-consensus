package protocols.agreement.utils;

import io.netty.buffer.ByteBuf;
import pt.unl.fct.di.novasys.network.data.Host;

import java.io.IOException;
import java.util.Objects;

public class Ballot implements Comparable<Ballot> {

    public static final Ballot BOTTOM = new Ballot(-1, null);

    private final int round;
    private final Host leader;

    public Ballot(int round, Host leader) {
        this.round = round;
        this.leader = leader;
    }

    public int getRound() {
        return round;
    }

    public Host getLeader() {
        return leader;
    }

    public static void serialize(Ballot ballot, ByteBuf out) {
        out.writeInt(ballot.round);
        out.writeBoolean(ballot.leader != null);
        if (ballot.leader != null) {
            try {
                Host.serializer.serialize(ballot.leader, out);
            } catch (IOException e) {
                throw new AssertionError("Failed to serialize ballot leader.", e);
            }
        }
    }

    public static Ballot deserialize(ByteBuf in) {
        int round = in.readInt();
        Host leader;
        try {
            leader = in.readBoolean() ? Host.serializer.deserialize(in) : null;
        } catch (IOException e) {
            throw new AssertionError("Failed to deserialize ballot leader.", e);
        }
        return new Ballot(round, leader);
    }

    @Override
    public int compareTo(Ballot other) {
        int roundCompare = Integer.compare(round, other.round);
        if (roundCompare != 0) {
            return roundCompare;
        }
        if (leader == null && other.leader == null) {
            return 0;
        }
        if (leader == null) {
            return -1;
        }
        if (other.leader == null) {
            return 1;
        }
        return leader.compareTo(other.leader);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Ballot)) {
            return false;
        }
        Ballot ballot = (Ballot) o;
        return round == ballot.round && Objects.equals(leader, ballot.leader);
    }

    @Override
    public int hashCode() {
        return Objects.hash(round, leader);
    }

    @Override
    public String toString() {
        return "Ballot{" +
                "round=" + round +
                ", leader=" + leader +
                '}';
    }
}
