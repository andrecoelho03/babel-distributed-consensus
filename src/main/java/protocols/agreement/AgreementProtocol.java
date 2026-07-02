package protocols.agreement;

public final class AgreementProtocol {

    public static final short PROTOCOL_ID = 100;
    public static final String CONFIG_KEY = "agreement_protocol";
    public static final String RAFT = "raft";
    public static final String MULTI_PAXOS = "multipaxos";

    private AgreementProtocol() {
    }
}
