package protocols.agreement;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import protocols.agreement.messages.multipaxos.*;
import protocols.agreement.notifications.DecidedNotification;
import protocols.agreement.notifications.JoinedNotification;
import protocols.agreement.notifications.LeaderChangeNotification;
import protocols.agreement.requests.AddReplicaRequest;
import protocols.agreement.requests.ProposeRequest;
import protocols.agreement.requests.RemoveReplicaRequest;
import protocols.agreement.timers.ElectionTimer;
import protocols.agreement.timers.HeartbeatTimer;
import protocols.agreement.utils.AcceptedValue;
import protocols.agreement.utils.Ballot;
import protocols.agreement.utils.SlotState;
import protocols.statemachine.notifications.ChannelReadyNotification;
import pt.unl.fct.di.novasys.babel.core.GenericProtocol;
import pt.unl.fct.di.novasys.babel.exceptions.HandlerRegistrationException;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.data.Host;

import java.io.IOException;
import java.util.*;

public class MultiPaxosAgreement extends GenericProtocol {

    private static final Logger logger = LogManager.getLogger(MultiPaxosAgreement.class);

    public static final short PROTOCOL_ID = AgreementProtocol.PROTOCOL_ID;
    public static final String PROTOCOL_NAME = "MultiPaxosAgreement";

    private Host myself;
    private Host currentLeader;
    private int channelId;
    private int joinedInstance;
    private List<Host> membership;

    private Ballot currentBallot;
    private Ballot promisedBallot;
    private boolean activeLeader;

    private boolean isElecting = false;

    private long electionTimerId;
    private long heartbeatTimerId;

    private Set<Host> prepareOkList = new HashSet<>();
    private List<AcceptedValue> acceptedValueList = new ArrayList<>();

    /* TIMERS */
    private final int heartbeatIntervalMs;
    private final int electionTimeoutMinMs;
    private final int electionTimeoutMaxMs;
    private final int electionTimeout;
    /* TIMERS */

    private final Map<Integer, SlotState> slots;
    private final Map<Integer, AcceptedValue> acceptedValues;

    public MultiPaxosAgreement(Properties props) throws IOException, HandlerRegistrationException {
        super(PROTOCOL_NAME, PROTOCOL_ID);
        this.joinedInstance = -1;
        this.membership = new LinkedList<>();
        this.currentBallot = Ballot.BOTTOM;
        this.promisedBallot = Ballot.BOTTOM;
        this.activeLeader = false;
        this.slots = new HashMap<>();
        this.acceptedValues = new HashMap<>();
        this.electionTimerId = -1;
        this.heartbeatTimerId = -1;

        registerRequestHandler(ProposeRequest.REQUEST_ID, this::uponProposeRequest);
        registerRequestHandler(AddReplicaRequest.REQUEST_ID, this::uponAddReplica);
        registerRequestHandler(RemoveReplicaRequest.REQUEST_ID, this::uponRemoveReplica);

        registerTimerHandler(ElectionTimer.TIMER_ID, this::uponElectionTimeout);
        registerTimerHandler(HeartbeatTimer.TIMER_ID, this::uponHeartbeatTimer);

        subscribeNotification(ChannelReadyNotification.NOTIFICATION_ID, this::uponChannelCreated);
        subscribeNotification(JoinedNotification.NOTIFICATION_ID, this::uponJoinedNotification);


        this.heartbeatIntervalMs = Integer.parseInt(
                props.getProperty("multipaxos.heartbeat_interval_ms", "150"));

        this.electionTimeoutMinMs = Integer.parseInt(
                props.getProperty("multipaxos.election_timeout_min_ms", "300"));

        this.electionTimeoutMaxMs = Integer.parseInt(
                props.getProperty("multipaxos.election_timeout_max_ms", "600"));

        Random r = new Random();
        this.electionTimeout = r.nextInt(this.electionTimeoutMaxMs - this.electionTimeoutMinMs) + this.electionTimeoutMinMs;
    }

    @Override
    public void init(Properties props) {
        electionTimerId = setupTimer(new ElectionTimer(), this.electionTimeout);

    }

    private void uponChannelCreated(ChannelReadyNotification notification, short sourceProto) {
        this.channelId = notification.getChannelId();
        this.myself = notification.getMyself();
        logger.info("Channel {} created, I am {}", channelId, myself);

        registerSharedChannel(channelId);
        registerMessageSerializers(channelId);
        registerMessageHandlers(channelId);
    }

    private void registerMessageSerializers(int cId) {
        registerMessageSerializer(cId, PrepareMessage.MSG_ID, PrepareMessage.serializer);
        registerMessageSerializer(cId, PrepareOkMessage.MSG_ID, PrepareOkMessage.serializer);
        registerMessageSerializer(cId, AcceptMessage.MSG_ID, AcceptMessage.serializer);
        registerMessageSerializer(cId, AcceptOkMessage.MSG_ID, AcceptOkMessage.serializer);
        registerMessageSerializer(cId, DecisionMessage.MSG_ID, DecisionMessage.serializer);
        registerMessageSerializer(cId, HeartbeatMessage.MSG_ID, HeartbeatMessage.serializer);
    }

    private void registerMessageHandlers(int cId) {
        try {
            registerMessageHandler(cId, PrepareMessage.MSG_ID, this::uponPrepareMessage, this::uponMsgFail);
            registerMessageHandler(cId, PrepareOkMessage.MSG_ID, this::uponPrepareOkMessage, this::uponMsgFail);
            registerMessageHandler(cId, AcceptMessage.MSG_ID, this::uponAcceptMessage, this::uponMsgFail);
            registerMessageHandler(cId, AcceptOkMessage.MSG_ID, this::uponAcceptOkMessage, this::uponMsgFail);
            registerMessageHandler(cId, DecisionMessage.MSG_ID, this::uponDecisionMessage, this::uponMsgFail);
            registerMessageHandler(cId, HeartbeatMessage.MSG_ID, this::uponHeartbeatMessage, this::uponMsgFail);
        } catch (HandlerRegistrationException e) {
            throw new AssertionError("Error registering Multi-Paxos message handlers.", e);
        }
    }

    private void uponJoinedNotification(JoinedNotification notification, short sourceProto) {
        this.joinedInstance = notification.getJoinInstance();
        this.membership = new ArrayList<>(notification.getMembership());
        this.currentLeader = membership.isEmpty() ? null : membership.get(0);
        this.currentBallot = new Ballot(0, currentLeader);
        this.activeLeader = myself != null && myself.equals(currentLeader);

        logger.info("Multi-Paxos starting at instance {}, membership: {}, initial leader: {}",
                joinedInstance, membership, currentLeader);

        if (currentLeader != null) {
            triggerNotification(new LeaderChangeNotification(currentLeader));
        }
    }

    private void uponProposeRequest(ProposeRequest request, short sourceProto) {
        logger.debug("Received {}", request);
        if (joinedInstance < 0) {
            logger.debug("Ignoring proposal before joining the agreement group.");
            return;
        }
        if (!isLeader()) {
            logger.debug("Ignoring local proposal because {} is not the current leader {}", myself, currentLeader);
            return;
        }

        SlotState slot = getOrCreateSlot(request.getInstance());
        slot.setProposedOpId(request.getOpId());
        slot.setProposedOperation(request.getOperation());
        slot.setProposalBallot(currentBallot);

        startPhaseTwo(slot);
    }

    private void uponPrepareMessage(PrepareMessage msg, Host host, short sourceProto, int channelId) {
        logger.debug("Received {} from {}", msg, host);

        if (!membership.contains(host)) {
            logger.debug("Ignoring Prepare from {} (not in membership)", host);
            return;
        }

        if(msg.getBallot().compareTo(promisedBallot) > 0){
            promisedBallot = msg.getBallot();
            currentBallot = msg.getBallot();
            currentLeader = msg.getBallot().getLeader();
            resetElectionTimeout();
        }

        List<AcceptedValue> undecided = new ArrayList<>();
        for (Map.Entry<Integer, AcceptedValue> entry : acceptedValues.entrySet()) {
            SlotState slot = slots.get(entry.getKey());
            if (slot == null || !slot.isDecided()) {
                undecided.add(entry.getValue());
            }
        }
        PrepareOkMessage prepareOkMessage = new PrepareOkMessage(promisedBallot, undecided);
        sendMessage(prepareOkMessage, host);
    }

    private void uponPrepareOkMessage(PrepareOkMessage msg, Host host, short sourceProto, int channelId) {
        logger.debug("Received {} from {}", msg, host);

        if (!membership.contains(host)) {
            logger.debug("Ignoring PrepareOk from {} (not in membership)", host);
            return;
        }

        if(this.prepareOkList.contains(host) || !this.isElecting) return;

        if(msg.getCurrentBallot().compareTo(currentBallot) > 0){
            preempt(msg.getCurrentBallot());
        }
        else{
            this.acceptedValueList.addAll(msg.getAcceptedValues());
            this.prepareOkList.add(host);

            if(this.prepareOkList.size() >= quorumSize()){
                this.activeLeader = true;
                this.currentLeader = myself;
                this.isElecting = false;

                recoverAcceptedValues(this.acceptedValueList);
                cancelElectionTimer();
                reAcceptValues();

                triggerNotification(new LeaderChangeNotification(myself));
                createHeartbeatTimer();
            }
        }
    }

    private void reAcceptValues(){
        for (AcceptedValue av : acceptedValues.values()) {
            SlotState slot = getOrCreateSlot(av.getInstance());
            if (!slot.isDecided()) {
                slot.setProposedOpId(av.getOpId());
                slot.setProposedOperation(av.getOperation());
                slot.setProposalBallot(currentBallot);
                startPhaseTwo(slot);
            }
        }
    }

    private void uponAcceptMessage(AcceptMessage msg, Host host, short sourceProto, int channelId) {
        logger.debug("Received {} from {}", msg, host);

        if (!membership.contains(host)) {
            logger.debug("Ignoring Accept from {} (not in membership)", host);
            return;
        }

        if(msg.getBallot().compareTo(currentBallot) >= 0){
            AcceptedValue acceptedValue = new AcceptedValue(msg.getInstance(),
                    msg.getBallot(),
                    msg.getOpId(),
                    msg.getOperation());
            this.acceptedValues.put(msg.getInstance(), acceptedValue);

            AcceptOkMessage acceptOkMessage = new AcceptOkMessage(msg.getInstance(), msg.getBallot());
            sendMessage(acceptOkMessage, host);
        }

    }

    private void uponAcceptOkMessage(AcceptOkMessage msg, Host host, short sourceProto, int channelId) {
        logger.debug("Received {} from {}", msg, host);

        if (!membership.contains(host)) {
            logger.debug("Ignoring AcceptOk from {} (not in membership)", host);
            return;
        }

        if (msg.getCurrentBallot().compareTo(currentBallot) > 0) {
            preempt(msg.getCurrentBallot());
            return;
        }

        SlotState slot = getOrCreateSlot(msg.getInstance());

        if (slot.isDecided()) return;

        slot.getAcceptOkQuorum().add(host);

        if (slot.getAcceptOkQuorum().size() >= quorumSize()) {
            broadcastDecision(slot);
        }
    }

    private void uponDecisionMessage(DecisionMessage msg, Host host, short sourceProto, int channelId) {
        logger.debug("Received {} from {}", msg, host);
        SlotState slot = getOrCreateSlot(msg.getInstance());
        slot.setDecided(true);
        slot.setProposedOpId(msg.getOpId());
        slot.setProposedOperation(msg.getOperation());

        if (!acceptedValues.containsKey(msg.getInstance())) {
            acceptedValues.put(msg.getInstance(), new AcceptedValue(
                msg.getInstance(),
                currentBallot,
                msg.getOpId(),
                msg.getOperation()
            ));
        }

        triggerNotification(new DecidedNotification(msg.getInstance(), msg.getOpId(), msg.getOperation()));
    }

    private void uponHeartbeatMessage(HeartbeatMessage msg, Host host, short sourceProto, int channelId){
        if (!membership.contains(host)) {
            logger.debug("Ignoring Heartbeat from {} (not in membership)", host);
            return;
        }

        if(msg.getBallot().compareTo(promisedBallot) >= 0){
            currentBallot = msg.getBallot();
            promisedBallot = msg.getBallot();

            Host newLeader = msg.getBallot().getLeader();
            if (!Objects.equals(currentLeader, newLeader)) {
                currentLeader = newLeader;
                triggerNotification(new LeaderChangeNotification(currentLeader));
            }

            resetElectionTimeout();
        }

    }

    private void startLeaderElection() {
        nextBallotAfter(currentBallot);

        PrepareMessage prepareMessage = new PrepareMessage(currentBallot);

        sendToMembership(prepareMessage);

        this.isElecting = true;
    }

    private void startPhaseTwo(SlotState slot) {
        AcceptMessage acceptMessage =
                    new AcceptMessage(
                            slot.getInstance(),
                            slot.getProposalBallot(),
                            slot.getProposedOpId(),
                            slot.getProposedOperation()
                    );

        sendToMembership(acceptMessage);
    }

    private void recoverAcceptedValues(List<AcceptedValue> values) {
        for(AcceptedValue receivedAcceptedValue : values){
            AcceptedValue currentValue = acceptedValues.get(receivedAcceptedValue.getInstance());

            if(currentValue == null || receivedAcceptedValue.getAcceptedBallot().compareTo(currentValue.getAcceptedBallot()) > 0){
                acceptedValues.put(receivedAcceptedValue.getInstance(), receivedAcceptedValue);
            }
        }

    }

    private void broadcastDecision(SlotState slot) {
        slot.setDecided(true);
        DecisionMessage decision = new DecisionMessage(
                slot.getInstance(),
                slot.getProposedOpId(),
                slot.getProposedOperation()
        );

        sendToMembership(decision);
        triggerNotification(new DecidedNotification(
                slot.getInstance(), slot.getProposedOpId(), slot.getProposedOperation()
        ));
    }

    private void preempt(Ballot higherBallot) {
        if(this.activeLeader){
            this.activeLeader = false;
            this.currentLeader = null;
            this.isElecting = false;

            cancelHeartbeatTimer();
        }

        this.prepareOkList.clear();
        this.acceptedValueList.clear();

        nextBallotAfter(higherBallot);
        createElectionTimer();
    }

    private boolean isLeader() {
        return myself != null && myself.equals(currentLeader) && activeLeader;
    }

    private void uponElectionTimeout(ElectionTimer timer, long timerId){
        if (timerId != electionTimerId) return;

        this.prepareOkList.clear();
        this.acceptedValueList.clear();

        startLeaderElection();
    }

    private void uponHeartbeatTimer(HeartbeatTimer timer, long timerId){
        if (timerId != heartbeatTimerId) return;

        HeartbeatMessage heartbeatMessage = new HeartbeatMessage(currentBallot);
        sendToMembership(heartbeatMessage);
    }

    private void resetElectionTimeout(){
        if (electionTimerId >= 0) cancelTimer(electionTimerId);
        electionTimerId = setupTimer(new ElectionTimer(), this.electionTimeout);
    }

    private void createElectionTimer(){
        if (electionTimerId >= 0) cancelTimer(electionTimerId);
        electionTimerId = setupTimer(new ElectionTimer(), this.electionTimeout);
    }

    private void cancelElectionTimer(){
        if (electionTimerId >= 0) cancelTimer(electionTimerId);
        electionTimerId = -1;
    }

    private void createHeartbeatTimer(){
        heartbeatTimerId = setupPeriodicTimer(new HeartbeatTimer(), this.heartbeatIntervalMs, this.heartbeatIntervalMs);
    }

    private void cancelHeartbeatTimer(){
        if (heartbeatTimerId >= 0) cancelTimer(heartbeatTimerId);
        heartbeatTimerId = -1;
    }

    private int quorumSize() {
        return membership.size() / 2 + 1;
    }

    private void nextBallotAfter(Ballot observedBallot) {
        int nextRound = Math.max(currentBallot.getRound(), observedBallot.getRound()) + 1;
        currentBallot = new Ballot(nextRound, myself);
    }

    private SlotState getOrCreateSlot(int instance) {
        return slots.computeIfAbsent(instance, SlotState::new);
    }

    private void sendToMembership(ProtoMessage message) {
        for (Host host : membership) {
            sendMessage(message, host);
        }
    }

    private void uponAddReplica(AddReplicaRequest request, short sourceProto) {
        Host replica = request.getReplica();
        if (membership.contains(replica)) return;

        membership.add(replica);
        openConnection(replica);

        if (activeLeader) {
            sendMessage(new HeartbeatMessage(currentBallot), replica);
            
            int startInstance = Math.max(0, request.getInstance() - 5000);
            for (Map.Entry<Integer, SlotState> entry : slots.entrySet()) {
                int inst = entry.getKey();
                if (inst >= startInstance) {
                    SlotState slot = entry.getValue();
                    if (slot.isDecided() && slot.getProposedOpId() != null) {
                        sendMessage(new DecisionMessage(slot.getInstance(), slot.getProposedOpId(), slot.getProposedOperation()), replica); // so the new replica gets the this slot information
                    }
                }
            }
        }

        logger.info("Added replica {} to membership, new quorum size: {}", replica, quorumSize());
    }

    private void uponRemoveReplica(RemoveReplicaRequest request, short sourceProto) {
        Host replica = request.getReplica();
        logger.info("Request received {}", request);
        logger.info("Removing replica {} from leader {}", replica, currentLeader);

        if (!membership.contains(replica)) return;

        membership.remove(replica);
        prepareOkList.remove(replica);
        closeConnection(replica);

        logger.info("Removed replica {} from membership. New membership: {}, new quorum size: {}",
                replica, membership, quorumSize());

        if (replica.equals(currentLeader)) {
            logger.info("Current leader {} was removed. Resetting leader to null.", currentLeader);
            currentLeader = null;
            activeLeader = false;
            triggerNotification(new LeaderChangeNotification(null));
            resetElectionTimeout();
        }

        if (myself.equals(replica)) {
            logger.info("I have been removed from the membership. Disabling active leader and timers.");
            activeLeader = false;
            cancelHeartbeatTimer();
            cancelElectionTimer();
        }
    }

    private void uponMsgFail(ProtoMessage msg, Host host, short destProto, Throwable throwable, int channelId) {
        logger.error("Message {} to {} failed, reason: {}", msg, host, throwable);
    }
}
