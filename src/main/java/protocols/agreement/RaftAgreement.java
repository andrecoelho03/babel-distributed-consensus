package protocols.agreement;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import protocols.agreement.messages.raft.AppendEntriesMessage;
import protocols.agreement.messages.raft.AppendEntriesReplyMessage;
import protocols.agreement.messages.raft.InstallSnapshotMessage;
import protocols.agreement.messages.raft.InstallSnapshotReplyMessage;
import protocols.agreement.messages.raft.RequestVoteMessage;
import protocols.agreement.messages.raft.RequestVoteReplyMessage;
import protocols.agreement.notifications.DecidedNotification;
import protocols.agreement.notifications.JoinedNotification;
import protocols.agreement.notifications.LeaderChangeNotification;
import protocols.agreement.notifications.SnapshotInstalledNotification;
import protocols.agreement.requests.AddReplicaRequest;
import protocols.agreement.requests.ProposeRequest;
import protocols.agreement.requests.RemoveReplicaRequest;
import protocols.agreement.timers.ElectionTimer;
import protocols.agreement.timers.HeartbeatTimer;
import protocols.agreement.utils.raft.RaftLogEntry;
import protocols.agreement.utils.raft.RaftPeerState;
import protocols.agreement.utils.raft.RaftRole;
import protocols.agreement.utils.raft.RaftSnapshotMetadata;
import protocols.app.HashApp;
import protocols.app.requests.CurrentSnapshotReply;
import protocols.app.requests.CurrentSnapshotRequest;
import protocols.app.requests.InstallSnapshotRequest;
import protocols.statemachine.notifications.ChannelReadyNotification;
import pt.unl.fct.di.novasys.babel.core.GenericProtocol;
import pt.unl.fct.di.novasys.babel.exceptions.HandlerRegistrationException;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.network.data.Host;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.UUID;

public class RaftAgreement extends GenericProtocol {

    private static final Logger logger = LogManager.getLogger(RaftAgreement.class);

    public static final short PROTOCOL_ID = AgreementProtocol.PROTOCOL_ID;
    public static final String PROTOCOL_NAME = "RaftAgreement";

    private final int heartbeatIntervalMs;
    private final int electionTimeoutMinMs;
    private final int electionTimeoutMaxMs;
    private final int snapshotThresholdEntries;
    private final int snapshotChunkSize;
    private final int maxAppendEntries;
    private final Random random;

    private Host myself;
    private Host currentLeader;
    private int channelId;
    private int joinedInstance;
    private List<Host> membership;

    private RaftRole role;
    private int currentTerm;
    private Host votedFor;
    private final List<RaftLogEntry> log;
    private int commitIndex;
    private int lastApplied;
    private RaftSnapshotMetadata snapshotMetadata;
    private byte[] currentSnapshot;
    private boolean snapshotRequestInFlight;

    private final Map<Host, RaftPeerState> peerStates;
    private final Set<Host> grantedVotes;
    private final Map<Integer, UUID> pendingProposals;
    private final ByteArrayOutputStream incomingSnapshot;
    private int incomingSnapshotIndex;
    private int incomingSnapshotTerm;

    private long electionTimerId;
    private long heartbeatTimerId;

    public RaftAgreement(Properties props) throws HandlerRegistrationException {
        super(PROTOCOL_NAME, PROTOCOL_ID);
        this.heartbeatIntervalMs = Integer.parseInt(props.getProperty("raft.heartbeat_interval_ms", "150"));
        this.electionTimeoutMinMs = Integer.parseInt(props.getProperty("raft.election_timeout_min_ms", "300"));
        this.electionTimeoutMaxMs = Integer.parseInt(props.getProperty("raft.election_timeout_max_ms", "600"));
        this.snapshotThresholdEntries = Math.max(1,
                Integer.parseInt(props.getProperty("raft.snapshot_threshold_entries", "1000")));
        this.snapshotChunkSize = Math.max(1,
                Integer.parseInt(props.getProperty("raft.snapshot_chunk_size", "8192")));
        this.maxAppendEntries = Math.max(1,
                Integer.parseInt(props.getProperty("raft.max_append_entries", "1024")));
        this.random = new Random();

        this.joinedInstance = -1;
        this.membership = new ArrayList<>();
        this.role = RaftRole.FOLLOWER;
        this.currentTerm = 0;
        this.votedFor = null;
        this.log = new ArrayList<>();
        this.commitIndex = -1;
        this.lastApplied = -1;
        this.snapshotMetadata = RaftSnapshotMetadata.EMPTY;
        this.currentSnapshot = new byte[0];
        this.snapshotRequestInFlight = false;
        this.peerStates = new HashMap<>();
        this.grantedVotes = new HashSet<>();
        this.pendingProposals = new HashMap<>();
        this.incomingSnapshot = new ByteArrayOutputStream();
        this.incomingSnapshotIndex = -1;
        this.incomingSnapshotTerm = 0;
        this.electionTimerId = -1;
        this.heartbeatTimerId = -1;

        registerRequestHandler(ProposeRequest.REQUEST_ID, this::uponProposeRequest);
        registerRequestHandler(AddReplicaRequest.REQUEST_ID, this::uponAddReplica);
        registerRequestHandler(RemoveReplicaRequest.REQUEST_ID, this::uponRemoveReplica);
        registerReplyHandler(CurrentSnapshotReply.REQUEST_ID, this::uponCurrentSnapshotReply);
        registerTimerHandler(ElectionTimer.TIMER_ID, this::uponElectionTimeout);
        registerTimerHandler(HeartbeatTimer.TIMER_ID, this::uponHeartbeatTimer);

        subscribeNotification(ChannelReadyNotification.NOTIFICATION_ID, this::uponChannelCreated);
        subscribeNotification(JoinedNotification.NOTIFICATION_ID, this::uponJoinedNotification);
    }

    @Override
    public void init(Properties props) {
        // Raft timers are armed after ChannelReady and Joined notifications provide network and membership state.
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
        registerMessageSerializer(cId, RequestVoteMessage.MSG_ID, RequestVoteMessage.serializer);
        registerMessageSerializer(cId, RequestVoteReplyMessage.MSG_ID, RequestVoteReplyMessage.serializer);
        registerMessageSerializer(cId, AppendEntriesMessage.MSG_ID, AppendEntriesMessage.serializer);
        registerMessageSerializer(cId, AppendEntriesReplyMessage.MSG_ID, AppendEntriesReplyMessage.serializer);
        registerMessageSerializer(cId, InstallSnapshotMessage.MSG_ID, InstallSnapshotMessage.serializer);
        registerMessageSerializer(cId, InstallSnapshotReplyMessage.MSG_ID, InstallSnapshotReplyMessage.serializer);
    }

    private void registerMessageHandlers(int cId) {
        try {
            registerMessageHandler(cId, RequestVoteMessage.MSG_ID, this::uponRequestVoteMessage, this::uponMsgFail);
            registerMessageHandler(cId, RequestVoteReplyMessage.MSG_ID, this::uponRequestVoteReplyMessage,
                    this::uponMsgFail);
            registerMessageHandler(cId, AppendEntriesMessage.MSG_ID, this::uponAppendEntriesMessage,
                    this::uponMsgFail);
            registerMessageHandler(cId, AppendEntriesReplyMessage.MSG_ID, this::uponAppendEntriesReplyMessage,
                    this::uponMsgFail);
            registerMessageHandler(cId, InstallSnapshotMessage.MSG_ID, this::uponInstallSnapshotMessage,
                    this::uponMsgFail);
            registerMessageHandler(cId, InstallSnapshotReplyMessage.MSG_ID, this::uponInstallSnapshotReplyMessage,
                    this::uponMsgFail);
        } catch (HandlerRegistrationException e) {
            throw new AssertionError("Error registering Raft message handlers.", e);
        }
    }

    private void uponJoinedNotification(JoinedNotification notification, short sourceProto) {
        this.joinedInstance = notification.getJoinInstance();
        this.membership = new ArrayList<>(notification.getMembership());
        this.currentLeader = null;
        this.role = RaftRole.FOLLOWER;
        this.peerStates.clear();
        for (Host host : membership) {
            if (!host.equals(myself)) {
                peerStates.put(host, new RaftPeerState(lastLogIndex() + 1, -1));
                openConnection(host);
            }
        }

        logger.info("Raft starting at instance {}, membership: {}", joinedInstance, membership);
        resetElectionTimer();
    }

    private void uponProposeRequest(ProposeRequest request, short sourceProto) {
        logger.debug("Received {}", request);
        // Uses ProposeRequest. Leader implementation should append a RaftLogEntry and start AppendEntries.
        if (role != RaftRole.LEADER) {
            logger.debug("Ignoring proposal because this replica is not the current Raft leader.");
            return;
        }

        int entryIndex = lastLogIndex() + 1;
        RaftLogEntry entry = new RaftLogEntry(entryIndex, currentTerm, request.getOpId(), request.getOperation());
        log.add(entry);
        pendingProposals.put(entryIndex, request.getOpId());
        for (Host host : peerStates.keySet()) {
            replicateToFollower(host);
        }

        maybeAdvanceCommitIndex();
    }

    private void uponElectionTimeout(ElectionTimer timer, long timerId) {
        if (timerId != electionTimerId) {
            return;
        }
        // Uses RequestVoteMessage. This should start a new election when no valid leader heartbeat is observed.
        startElection();
    }


    private void becomeCandidate() {
        role = RaftRole.CANDIDATE;
        updateCurrentLeader(null);
    }


    private void startElection() {
        if (role == RaftRole.LEADER) {
            return;
        }
        currentTerm += 1;
        becomeCandidate();
        votedFor = myself;
        resetElectionTimer();
        grantedVotes.clear();
        grantedVotes.add(myself); // vote for self

        // Paper §5.2: send RequestVote RPCs to all other servers in parallel.
        RequestVoteMessage msg = new RequestVoteMessage(currentTerm, myself, lastLogIndex(), lastLogTerm());
        for (Host host : membership) {
            if (!host.equals(myself)) {
                sendMessage(msg, host);
            }
        }

        // Special case: single-node cluster wins immediately with its self-vote.
        if (grantedVotes.size() >= quorumSize()) {
            becomeLeader();
        }

        logger.info("Started election for term {}", currentTerm);
    }


    private void becomeFollower(int term, Host leader) {
        // Used when any RPC carries a higher term or a valid AppendEntries leader is observed.
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = null;
        }

        role = RaftRole.FOLLOWER;
        updateCurrentLeader(leader);
        grantedVotes.clear();

        if (heartbeatTimerId >= 0) {
            cancelTimer(heartbeatTimerId);
            heartbeatTimerId = -1;
        }

        resetElectionTimer();
    }


    private void becomeLeader() {
        if (role == RaftRole.LEADER) {
            return;
        }
        this.role = RaftRole.LEADER;
        updateCurrentLeader(myself);
        if (electionTimerId >= 0) {
            cancelTimer(electionTimerId);
            electionTimerId = -1;
        }
        if (heartbeatTimerId >= 0) {
            cancelTimer(heartbeatTimerId);
            heartbeatTimerId = -1;
        }

        // Paper §5.3: re-initialize nextIndex and matchIndex after election.
        for (Host host : peerStates.keySet()) {
            peerStates.put(host, new RaftPeerState(lastLogIndex() + 1, -1));
        }

        grantedVotes.clear();

        // Paper §5.2: send initial heartbeats immediately upon election.
        heartbeatTimerId = setupPeriodicTimer(new HeartbeatTimer(), 0, heartbeatIntervalMs);
        sendHeartbeats();

        logger.info("Became leader for term {}", currentTerm);
    }


    // Paper §5.2: handle RequestVote RPCs
    private void uponRequestVoteMessage(RequestVoteMessage msg, Host host, short sourceProto, int channelId) {
        logger.debug("Received {} from {}", msg, host);

        if (msg.getTerm() < currentTerm) {
            sendMessage(new RequestVoteReplyMessage(currentTerm, false), host);
            return;
        }

        if (msg.getTerm() > currentTerm) {
            becomeFollower(msg.getTerm(), null);
        }

        boolean canVoteForCandidate = votedFor == null || votedFor.equals(msg.getCandidateId());
        boolean candidateLogOk = isCandidateLogUpToDate(msg.getLastLogIndex(), msg.getLastLogTerm());

        if (canVoteForCandidate && candidateLogOk) {
            votedFor = msg.getCandidateId();
            resetElectionTimer();
            sendMessage(new RequestVoteReplyMessage(currentTerm, true), host);
            return;
        }

        sendMessage(new RequestVoteReplyMessage(currentTerm, false), host);
    }

    private boolean isCandidateLogUpToDate(int candidateLastLogIndex, int candidateLastLogTerm) {
        int localLastLogTerm = lastLogTerm();
        if (candidateLastLogTerm != localLastLogTerm) {
            return candidateLastLogTerm > localLastLogTerm;
        }
        return candidateLastLogIndex >= lastLogIndex();
    }


    private void uponRequestVoteReplyMessage(RequestVoteReplyMessage msg, Host host, short sourceProto,
                                             int channelId) {
        logger.debug("Received {} from {}", msg, host);


        if (msg.getTerm() > currentTerm) {
            becomeFollower(msg.getTerm(), null);
            return;
        }

        if (role != RaftRole.CANDIDATE) {
            return;
        }

        if (msg.getTerm() < currentTerm || !msg.isVoteGranted()) {
            return;
        }

        grantedVotes.add(host);
        if (grantedVotes.size() >= quorumSize()) {
            becomeLeader();
        }
    }

    // Paper §5.3: handle AppendEntries RPCs
    // Analyze
    private void uponAppendEntriesMessage(AppendEntriesMessage msg, Host host, short sourceProto, int channelId) {
        logger.debug("Received {} from {}", msg, host);

        if (msg.getTerm() < currentTerm) {
            sendMessage(new AppendEntriesReplyMessage(currentTerm, false, lastLogIndex()), host);
            return;
        }

        // A valid leader exists — always update state and reset timer before log checks.
        // Paper §5.2: any AppendEntries from a current-or-higher term counts as leader communication.
        if (msg.getTerm() > currentTerm) {
            becomeFollower(msg.getTerm(), msg.getLeaderId());
        } else {
            if (currentLeader != null && !currentLeader.equals(msg.getLeaderId())) {
                logger.error("Observed conflicting leader {} for term {}; current leader is {}",
                        msg.getLeaderId(), msg.getTerm(), currentLeader);
            }

            if (role != RaftRole.FOLLOWER) {
                becomeFollower(msg.getTerm(), msg.getLeaderId());
            } else {
                updateCurrentLeader(msg.getLeaderId());
                resetElectionTimer();
            }
        }
        // Paper §5.3 rule 2: reject if log doesn't contain prevLogIndex/prevLogTerm.
        if (!containsEntryWithTerm(msg.getPrevLogIndex(), msg.getPrevLogTerm())) { // analyze : snapshot case
            sendMessage(new AppendEntriesReplyMessage(currentTerm, false, lastLogIndex()), host);
            return;
        }

        // Paper §5.3 rules 3 & 4: resolve conflicts and append new entries.
        for (RaftLogEntry newEntry : msg.getEntries()) {
            if (newEntry.getIndex() <= snapshotMetadata.getLastIncludedIndex()) {
                continue;
            }
            RaftLogEntry localEntry = null;

            for (RaftLogEntry entry : log) {
                if (entry.getIndex() == newEntry.getIndex()) {
                    localEntry = entry;
                    break;
                }
            }

            if (localEntry != null && localEntry.getTerm() != newEntry.getTerm()) {
                // Conflicting entry: delete it and everything after, then append.
                log.removeIf(entry -> entry.getIndex() >= newEntry.getIndex());
                log.add(newEntry);
            } else if (localEntry == null) {
                log.add(newEntry);
            }
            // else: identical entry already present — skip (idempotent, §5.5)
        }

        int lastLeaderEntryIndex = msg.getPrevLogIndex();
        if (!msg.getEntries().isEmpty()) {
            lastLeaderEntryIndex = msg.getEntries().get(msg.getEntries().size() - 1).getIndex();
        }


        // Paper §5.3 rule 5: advance commitIndex.
        if (msg.getLeaderCommit() > commitIndex) {
            commitIndex = Math.min(msg.getLeaderCommit(), lastLeaderEntryIndex);
            applyCommittedEntries();
        }

        sendMessage(new AppendEntriesReplyMessage(currentTerm, true, lastLeaderEntryIndex), host);
    }

    private void uponAppendEntriesReplyMessage(AppendEntriesReplyMessage msg, Host host, short sourceProto,
                                               int channelId) {
        logger.debug("Received {} from {}", msg, host);
        // Uses AppendEntriesReplyMessage. Leader should update nextIndex/matchIndex and maybe commit entries.

        // If an RPC request or response contains a term T greater than currentTerm: set currentTerm = T and convert to follower (§5.1)
        if (msg.getTerm() > currentTerm) {
            becomeFollower(msg.getTerm(), null);
            return;
        }

        if (role != RaftRole.LEADER) {
            return;
        }

        if (msg.getTerm() < currentTerm) {
            return;
        }

        RaftPeerState peerState = peerStates.get(host);
        if (peerState == null) {
            return;
        }
        peerState.setAppendInFlight(false);
        if (msg.isSuccess()) {
            peerState.setMatchIndex(msg.getMatchIndex());
            peerState.setNextIndex(msg.getMatchIndex() + 1);
            maybeAdvanceCommitIndex();
            if (peerState.getNextIndex() <= lastLogIndex()) {
                replicateToFollower(host);
            }
        } else {
            peerState.setNextIndex(Math.max(snapshotMetadata.getLastIncludedIndex(), peerState.getNextIndex() - 1));
            replicateToFollower(host);
        }
    }

    private void uponHeartbeatTimer(HeartbeatTimer timer, long timerId) {
        if (timerId != heartbeatTimerId) {
            return;
        }
        sendHeartbeats();
    }

    private void sendHeartbeats() {
        // Uses AppendEntriesMessage with an empty entries list to maintain leadership.
        if (role != RaftRole.LEADER) {
            return;
        }
        for (Host host : peerStates.keySet()) {
            replicateToFollower(host);
        }
    }


    private void replicateToFollower(Host follower) {
        RaftPeerState peerState = peerStates.get(follower);
        if (peerState == null) {
            return;
        }

        if (peerState.isAppendInFlight()) {
            return;
        }

        int nextIndex = peerState.getNextIndex();
        if (nextIndex <= snapshotMetadata.getLastIncludedIndex()) {
            peerState.setAppendInFlight(true);
            sendInstallSnapshotChunk(follower, 0);
            return;
        }

        int prevLogIndex = nextIndex - 1;
        int prevLogTerm = termAt(prevLogIndex);
        if (prevLogTerm < 0) {
            logger.warn("Cannot replicate to {} because term for prevLogIndex {} is unknown", follower, prevLogIndex);
            return;
        }

        List<RaftLogEntry> entries = new ArrayList<>(maxAppendEntries);
        if (lastLogIndex() >= nextIndex) {
            for (RaftLogEntry entry : log) {
                if (entry.getIndex() >= nextIndex) {
                    entries.add(entry);
                    if (entries.size() >= maxAppendEntries) {
                        break;
                    }
                }
            }
        }

        peerState.setAppendInFlight(true);

        sendMessage(new AppendEntriesMessage(currentTerm, myself, prevLogIndex, prevLogTerm, entries, commitIndex), follower);
    }


    private void maybeAdvanceCommitIndex() {
        // Reads matchIndex values and currentTerm. Leader should only commit current-term entries by majority.
        if (role != RaftRole.LEADER) {
            return;
        }
        for (int candidateIndex = lastLogIndex(); candidateIndex > commitIndex; candidateIndex--) {
            int candidateTerm = termAt(candidateIndex);
            if (candidateTerm < 0) {
                logger.warn("Cannot consider index {} for commit because term is unknown", candidateIndex);
                continue;
            }
            if (candidateTerm != currentTerm) {
                continue;
            }
            int replicatedCount = 1;

            for (RaftPeerState peerState : peerStates.values()) {
                if (peerState.getMatchIndex() >= candidateIndex) {
                    replicatedCount++;
                }
            }
            if (replicatedCount >= quorumSize()) {
                commitIndex = candidateIndex;
                applyCommittedEntries();
                return;
            }
        }
    }

    private void applyCommittedEntries() {
        // Emits DecidedNotification for committed entries in order.
        while (lastApplied < commitIndex) {
            int nextToApply = lastApplied + 1;
            RaftLogEntry entry = null;
            for (RaftLogEntry logEntry : log) {
                if (logEntry.getIndex() == nextToApply) {
                    entry = logEntry;
                    break;
                }
            }
            if (entry == null) {
                logger.error("Committed log entry at index {} not found in log. Stopping apply loop.", nextToApply);
                break;
            }


            lastApplied = nextToApply;
            pendingProposals.remove(lastApplied);
            triggerNotification(new DecidedNotification(lastApplied, entry.getOpId(), entry.getOperation()));

        }
        if (snapshotRequestInFlight) {
            return;
        }
        if (lastApplied - snapshotMetadata.getLastIncludedIndex() >= snapshotThresholdEntries) {
            snapshotRequestInFlight = true;
            sendRequest(new CurrentSnapshotRequest(lastApplied), HashApp.PROTO_ID);
        }
    }


    private void uponCurrentSnapshotReply(CurrentSnapshotReply reply, short sourceProto) {
        logger.debug("Received {}", reply);
        snapshotRequestInFlight = false;

        int lastIncludedIndex = reply.getInstance();
        if (lastIncludedIndex <= snapshotMetadata.getLastIncludedIndex() || lastIncludedIndex > lastApplied) {
            return;
        }

        int lastIncludedTerm = termAt(lastIncludedIndex);
        if (lastIncludedTerm < 0) {
            logger.warn("Ignoring snapshot for instance {} because its term is unknown", lastIncludedIndex);
            return;
        }

        currentSnapshot = Arrays.copyOf(reply.getState(), reply.getState().length);
        snapshotMetadata = new RaftSnapshotMetadata(lastIncludedIndex, lastIncludedTerm);
        truncateLogThrough(lastIncludedIndex);
    }

    private void sendInstallSnapshotChunk(Host follower, int offset) {
        if (currentSnapshot.length == 0 && snapshotMetadata.getLastIncludedIndex() < 0) {
            return;
        }

        int safeOffset = Math.max(0, Math.min(offset, currentSnapshot.length));
        int bytesToSend = Math.min(snapshotChunkSize, currentSnapshot.length - safeOffset);
        byte[] chunk = Arrays.copyOfRange(currentSnapshot, safeOffset, safeOffset + bytesToSend);
        boolean done = safeOffset + bytesToSend >= currentSnapshot.length;

        sendMessage(new InstallSnapshotMessage(currentTerm, myself, snapshotMetadata.getLastIncludedIndex(),
                snapshotMetadata.getLastIncludedTerm(), safeOffset, chunk, done), follower);
    }

    private void uponInstallSnapshotMessage(InstallSnapshotMessage msg, Host host, short sourceProto, int channelId) {
        logger.debug("Received {} from {}", msg, host);

        if (msg.getTerm() < currentTerm) {
            sendMessage(new InstallSnapshotReplyMessage(currentTerm, snapshotMetadata.getLastIncludedIndex(),
                    0, false), host);
            return;
        }

        if (msg.getTerm() > currentTerm || role != RaftRole.FOLLOWER) {
            becomeFollower(msg.getTerm(), msg.getLeaderId());
        } else {
            updateCurrentLeader(msg.getLeaderId());
            resetElectionTimer();
        }

        if (msg.getLastIncludedIndex() <= snapshotMetadata.getLastIncludedIndex()) {
            sendMessage(new InstallSnapshotReplyMessage(currentTerm, snapshotMetadata.getLastIncludedIndex(), currentSnapshot.length, true), host);
            return;
        }

        if (msg.getOffset() == 0 || msg.getLastIncludedIndex() != incomingSnapshotIndex) {
            incomingSnapshot.reset();
            incomingSnapshotIndex = msg.getLastIncludedIndex();
            incomingSnapshotTerm = msg.getLastIncludedTerm();
        }

        if (msg.getOffset() != incomingSnapshot.size()) {
            sendMessage(new InstallSnapshotReplyMessage(currentTerm, incomingSnapshotIndex,
                    incomingSnapshot.size(), false), host);
            return;
        }

        incomingSnapshot.write(msg.getData(), 0, msg.getData().length);
        int bytesStored = incomingSnapshot.size();

        if (!msg.isDone()) {
            sendMessage(new InstallSnapshotReplyMessage(currentTerm, incomingSnapshotIndex, bytesStored, false), host);
            return;
        }

        byte[] snapshot = incomingSnapshot.toByteArray();
        installReceivedSnapshot(incomingSnapshotIndex, incomingSnapshotTerm, snapshot);
        incomingSnapshot.reset();
        sendMessage(new InstallSnapshotReplyMessage(currentTerm, snapshotMetadata.getLastIncludedIndex(),
                bytesStored, true), host);
    }

    private void uponInstallSnapshotReplyMessage(InstallSnapshotReplyMessage msg, Host host, short sourceProto,
                                                 int channelId) {
        logger.debug("Received {} from {}", msg, host);

        if (msg.getTerm() > currentTerm) {
            becomeFollower(msg.getTerm(), null);
            return;
        }

        if (role != RaftRole.LEADER) {
            return;
        }

        if (msg.getTerm() < currentTerm) {
            return;
        }

        RaftPeerState peerState = peerStates.get(host);
        if (peerState == null) {
            return;
        }

        if (msg.getLastIncludedIndex() != snapshotMetadata.getLastIncludedIndex()) {
            peerState.setAppendInFlight(false);
            replicateToFollower(host);
            return;
        }

        if (msg.isDone()) {
            peerState.setAppendInFlight(false);
            peerState.setMatchIndex(Math.max(peerState.getMatchIndex(), msg.getLastIncludedIndex()));
            peerState.setNextIndex(Math.max(peerState.getNextIndex(), msg.getLastIncludedIndex() + 1));
            replicateToFollower(host);
        } else {
            sendInstallSnapshotChunk(host, msg.getBytesStored());
        }
    }

    private void installReceivedSnapshot(int lastIncludedIndex, int lastIncludedTerm, byte[] snapshot) {
        if (lastIncludedIndex <= snapshotMetadata.getLastIncludedIndex()) {
            return;
        }

        currentSnapshot = Arrays.copyOf(snapshot, snapshot.length);
        snapshotMetadata = new RaftSnapshotMetadata(lastIncludedIndex, lastIncludedTerm);
        commitIndex = Math.max(commitIndex, lastIncludedIndex);
        lastApplied = Math.max(lastApplied, lastIncludedIndex);
        trimLogAfterInstalledSnapshot(lastIncludedIndex, lastIncludedTerm);
        sendRequest(new InstallSnapshotRequest(currentSnapshot), HashApp.PROTO_ID);
        triggerNotification(new SnapshotInstalledNotification(lastIncludedIndex));
        logger.info("Installed snapshot through index {} term {} with {} bytes",
                lastIncludedIndex, lastIncludedTerm, currentSnapshot.length);
    }

    private void truncateLogThrough(int lastIncludedIndex) {
        log.removeIf(entry -> entry.getIndex() <= lastIncludedIndex);
        pendingProposals.keySet().removeIf(index -> index <= lastIncludedIndex);
    }

    private void trimLogAfterInstalledSnapshot(int lastIncludedIndex, int lastIncludedTerm) {
        boolean keepSuffix = log.stream()
                .anyMatch(entry -> entry.getIndex() == lastIncludedIndex && entry.getTerm() == lastIncludedTerm);
        if (keepSuffix) {
            log.removeIf(entry -> entry.getIndex() <= lastIncludedIndex);
        } else {
            log.clear();
        }
    }


    private int lastLogIndex() {
        if (log.isEmpty()) {
            return snapshotMetadata.getLastIncludedIndex();
        }
        return log.get(log.size() - 1).getIndex();
    }

    private int lastLogTerm() {
        if (log.isEmpty()) {
            return snapshotMetadata.getLastIncludedTerm();
        }
        return log.get(log.size() - 1).getTerm();
    }

    private boolean containsEntryWithTerm(int index, int term) {
        if (index == snapshotMetadata.getLastIncludedIndex()) {
            return term == snapshotMetadata.getLastIncludedTerm();
        }
        if (index < snapshotMetadata.getLastIncludedIndex()) {
            return false;
        }
        for (RaftLogEntry entry : log) {
            if (entry.getIndex() == index) {
                return entry.getTerm() == term;
            }
        }
        return false;
    }

    private int termAt(int index) {
        if (index == snapshotMetadata.getLastIncludedIndex()) {
            return snapshotMetadata.getLastIncludedTerm();
        }
        if (index < snapshotMetadata.getLastIncludedIndex()) {
            return -1;
        }
        for (RaftLogEntry entry : log) {
            if (entry.getIndex() == index) {
                return entry.getTerm();
            }
        }
        return -1;
    }


    private void resetElectionTimer() {
        if (electionTimerId >= 0) {
            cancelTimer(electionTimerId);
        }
        int timeout = electionTimeoutMinMs + random.nextInt(electionTimeoutMaxMs - electionTimeoutMinMs + 1);
        electionTimerId = setupTimer(new ElectionTimer(), timeout);
    }

    private int quorumSize() {
        return membership.size() / 2 + 1;
    }

    private void updateCurrentLeader(Host leader) {
        if (!Objects.equals(currentLeader, leader)) {
            currentLeader = leader;
            triggerNotification(new LeaderChangeNotification(leader));
        }
    }

    private void uponAddReplica(AddReplicaRequest request, short sourceProto) {
        Host replica = request.getReplica();
        if (membership.contains(replica)) return;

        membership.add(replica);

        if (role == RaftRole.LEADER) {
            openConnection(replica);
            peerStates.put(replica, new RaftPeerState(request.getInstance(), request.getInstance() - 1));
            replicateToFollower(replica);
        }

        logger.info("Added replica {} to membership, new quorum size: {}", replica, (membership.size() / 2 + 1));
    }

    private void uponRemoveReplica(RemoveReplicaRequest request, short sourceProto) {
        Host replica = request.getReplica();
        logger.info("Request received {}", request);
        logger.info("Removing replica {} from leader {}", replica, currentLeader);

        if (!membership.contains(replica)) return;

        membership.remove(replica);
        peerStates.remove(replica);
        closeConnection(replica);

        logger.info("Removed replica {} from membership. New membership: {}, new quorum size: {}",
                replica, membership, quorumSize());

        if (replica.equals(currentLeader)) {
            logger.info("Current leader {} was removed. Resetting leader to null.", currentLeader);
            updateCurrentLeader(null);
            resetElectionTimer();
        }

        if (myself.equals(replica)) {
            logger.info("I have been removed from the membership. Disabling active leader and timers.");
            role = RaftRole.FOLLOWER;
            if (heartbeatTimerId >= 0) {
                cancelTimer(heartbeatTimerId);
                heartbeatTimerId = -1;
            }
            if (electionTimerId >= 0) {
                cancelTimer(electionTimerId);
                electionTimerId = -1;
            }
        }
    }

    private void uponMsgFail(ProtoMessage msg, Host host, short destProto, Throwable throwable, int channelId) {
        logger.error("Message {} to {} failed, reason: {}", msg, host, throwable);
        RaftPeerState peerState = peerStates.get(host);
        if (peerState != null) {
            peerState.setAppendInFlight(false);
        }
        if (membership != null && membership.contains(host)) {
            openConnection(host);
        }
    }
}

