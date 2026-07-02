package protocols.agreement.utils.raft;

public class RaftSnapshotMetadata {

    public static final RaftSnapshotMetadata EMPTY = new RaftSnapshotMetadata(-1, 0);

    private final int lastIncludedIndex;
    private final int lastIncludedTerm;

    public RaftSnapshotMetadata(int lastIncludedIndex, int lastIncludedTerm) {
        this.lastIncludedIndex = lastIncludedIndex;
        this.lastIncludedTerm = lastIncludedTerm;
    }

    public int getLastIncludedIndex() {
        return lastIncludedIndex;
    }

    public int getLastIncludedTerm() {
        return lastIncludedTerm;
    }

    @Override
    public String toString() {
        return "RaftSnapshotMetadata{" +
                "lastIncludedIndex=" + lastIncludedIndex +
                ", lastIncludedTerm=" + lastIncludedTerm +
                '}';
    }
}
