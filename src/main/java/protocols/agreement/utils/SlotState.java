package protocols.agreement.utils;

import pt.unl.fct.di.novasys.network.data.Host;

import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

public class SlotState {

    private final int instance;
    private UUID proposedOpId;
    private byte[] proposedOperation;
    private Ballot proposalBallot;
    private boolean decided;
    private final Set<Host> acceptOkQuorum;

    public SlotState(int instance) {
        this.instance = instance;
        this.proposalBallot = Ballot.BOTTOM;
        this.acceptOkQuorum = new HashSet<>();
    }

    public int getInstance() {
        return instance;
    }

    public UUID getProposedOpId() {
        return proposedOpId;
    }

    public void setProposedOpId(UUID proposedOpId) {
        this.proposedOpId = proposedOpId;
    }

    public byte[] getProposedOperation() {
        return proposedOperation;
    }

    public void setProposedOperation(byte[] proposedOperation) {
        this.proposedOperation = proposedOperation;
    }

    public Ballot getProposalBallot() {
        return proposalBallot;
    }

    public void setProposalBallot(Ballot proposalBallot) {
        this.proposalBallot = proposalBallot;
    }

    public boolean isDecided() {
        return decided;
    }

    public void setDecided(boolean decided) {
        this.decided = decided;
    }

    public Set<Host> getAcceptOkQuorum() {
        return acceptOkQuorum;
    }
}
