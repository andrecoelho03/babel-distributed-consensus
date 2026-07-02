package protocols.agreement.utils.raft;

public class RaftPeerState {

    private int nextIndex;
    private int matchIndex;
    private boolean appendInFlight;
    private int appendInFlightLastIndex;

    public RaftPeerState(int nextIndex, int matchIndex) {
        this.nextIndex = nextIndex;
        this.matchIndex = matchIndex;
        this.appendInFlight = false;
        this.appendInFlightLastIndex = -1;
    }

    public int getNextIndex() {
        return nextIndex;
    }

    public void setNextIndex(int nextIndex) {
        this.nextIndex = nextIndex;
    }

    public int getMatchIndex() {
        return matchIndex;
    }

    public void setMatchIndex(int matchIndex) {
        this.matchIndex = matchIndex;
    }

    public boolean isAppendInFlight() {
        return appendInFlight;
    }

    public void setAppendInFlight(boolean appendInFlight) {
        this.appendInFlight = appendInFlight;
        if (!appendInFlight) {
            this.appendInFlightLastIndex = -1;
        }
    }

    public int getAppendInFlightLastIndex() {
        return appendInFlightLastIndex;
    }

    public void markAppendInFlight(int appendInFlightLastIndex) {
        this.appendInFlight = true;
        this.appendInFlightLastIndex = appendInFlightLastIndex;
    }

    public void clearAppendInFlight() {
        this.appendInFlight = false;
        this.appendInFlightLastIndex = -1;
    }

    @Override
    public String toString() {
        return "RaftPeerState{" +
                "nextIndex=" + nextIndex +
                ", matchIndex=" + matchIndex +
                ", appendInFlight=" + appendInFlight +
                ", appendInFlightLastIndex=" + appendInFlightLastIndex +
                '}';
    }
}
