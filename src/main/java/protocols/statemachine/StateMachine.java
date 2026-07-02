package protocols.statemachine;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import protocols.agreement.AgreementProtocol;
import protocols.agreement.notifications.DecidedNotification;
import protocols.agreement.notifications.JoinedNotification;
import protocols.agreement.notifications.LeaderChangeNotification;
import protocols.agreement.notifications.SnapshotInstalledNotification;
import protocols.agreement.requests.AddReplicaRequest;
import protocols.agreement.requests.ProposeRequest;
import protocols.app.HashApp;
import protocols.app.requests.CurrentSnapshotReply;
import protocols.app.requests.CurrentSnapshotRequest;
import protocols.app.requests.InstallSnapshotRequest;
import protocols.statemachine.messages.AddReplicaMessage;
import protocols.statemachine.messages.ForwardMessage;
import protocols.statemachine.messages.SnapshotReplyMessage;
import protocols.statemachine.messages.SnapshotRequestMessage;
import protocols.statemachine.messages.RemoveReplicaMessage;
import protocols.agreement.requests.RemoveReplicaRequest;
import protocols.statemachine.notifications.ChannelReadyNotification;
import protocols.statemachine.notifications.ClientRequestReply;
import protocols.statemachine.requests.OrderRequest;
import protocols.statemachine.timers.RetryConnectionTimer;
import pt.unl.fct.di.novasys.babel.core.GenericProtocol;
import pt.unl.fct.di.novasys.babel.exceptions.HandlerRegistrationException;
import pt.unl.fct.di.novasys.babel.generic.ProtoMessage;
import pt.unl.fct.di.novasys.channel.tcp.TCPChannel;
import pt.unl.fct.di.novasys.channel.tcp.events.InConnectionDown;
import pt.unl.fct.di.novasys.channel.tcp.events.InConnectionUp;
import pt.unl.fct.di.novasys.channel.tcp.events.OutConnectionDown;
import pt.unl.fct.di.novasys.channel.tcp.events.OutConnectionFailed;
import pt.unl.fct.di.novasys.channel.tcp.events.OutConnectionUp;
import pt.unl.fct.di.novasys.network.data.Host;

import static java.lang.Runtime.getRuntime;

/**
 * This is NOT fully functional StateMachine implementation.
 * This is simply an example of things you can do, and can be used as a starting point.
 *
 * You are free to change/delete anything in this class, including its fields.
 * The only thing that you cannot change are the notifications/requests between the StateMachine and the APPLICATION
 * You can change the requests/notification between the StateMachine and AGREEMENT protocol, however make sure it is
 * coherent with the specification shown in the project description.
 *
 * Do not assume that any logic implemented here is correct, think for yourself!
 */

public class StateMachine extends GenericProtocol {
    private static final Logger logger = LogManager.getLogger(StateMachine.class);

    private enum State {JOINING, ACTIVE}

    //Protocol information, to register in babel
    public static final String PROTOCOL_NAME = "StateMachine";
    public static final short PROTOCOL_ID = 200;

    private final Host self;     //My own address/port
    private final int channelId; //Id of the created channel

    private State state;
    private List<Host> membership;
    private int nextInstance;

    private Host currLeader;
    private Map<UUID, byte[]> pendingOps; // ops proposed but not yet decided

    private Map<Integer, DecidedNotification> pendingExec;
    private int nextExecInstance = 0;

    private Map<Host, Integer> attemptConnection;

    private Host toDeliverSnapshot;
    private SnapshotReplyMessage pendingSnapshotReply;

    public StateMachine(Properties props) throws IOException, HandlerRegistrationException {
        super(PROTOCOL_NAME, PROTOCOL_ID);
        nextInstance = 0;
        currLeader = null;
        pendingOps = new HashMap<>();
        pendingExec = new HashMap<>();
        attemptConnection = new HashMap<>();

        String address = props.getProperty("babel.address");
        String port = props.getProperty("babel.port");

        logger.info("Listening on {}:{}", address, port);
        this.self = new Host(InetAddress.getByName(address), Integer.parseInt(port));

        Properties channelProps = new Properties();
        channelProps.setProperty(TCPChannel.ADDRESS_KEY, address);
        channelProps.setProperty(TCPChannel.PORT_KEY, port); //The port to bind to
        channelProps.setProperty(TCPChannel.HEARTBEAT_INTERVAL_KEY, "1000");
        channelProps.setProperty(TCPChannel.HEARTBEAT_TOLERANCE_KEY, "3000");
        channelProps.setProperty(TCPChannel.CONNECT_TIMEOUT_KEY, "1000");
        channelId = createChannel(TCPChannel.NAME, channelProps);

        /*-------------------- Register Channel Events ------------------------------- */
        registerChannelEventHandler(channelId, OutConnectionDown.EVENT_ID, this::uponOutConnectionDown);
        registerChannelEventHandler(channelId, OutConnectionFailed.EVENT_ID, this::uponOutConnectionFailed);
        registerChannelEventHandler(channelId, OutConnectionUp.EVENT_ID, this::uponOutConnectionUp);
        registerChannelEventHandler(channelId, InConnectionUp.EVENT_ID, this::uponInConnectionUp);
        registerChannelEventHandler(channelId, InConnectionDown.EVENT_ID, this::uponInConnectionDown);

        /*--------------------- Register Message Serializers ----------------------------- */
        registerMessageSerializer(channelId, ForwardMessage.MSG_ID, ForwardMessage.serializer);
        registerMessageSerializer(channelId, SnapshotRequestMessage.MSG_ID, SnapshotRequestMessage.serializer);
        registerMessageSerializer(channelId, SnapshotReplyMessage.MSG_ID, SnapshotReplyMessage.serializer);
        registerMessageSerializer(channelId, AddReplicaMessage.MSG_ID, AddReplicaMessage.serializer);
        registerMessageSerializer(channelId, RemoveReplicaMessage.MSG_ID, RemoveReplicaMessage.serializer);

        /*--------------------- Register Message Handlers ----------------------------- */
        registerMessageHandler(channelId, ForwardMessage.MSG_ID, this::uponForwardMessage, this::uponMsgFail);
        registerMessageHandler(channelId, SnapshotRequestMessage.MSG_ID, this::uponSnapshotRequestMessage, this::uponMsgFail);
        registerMessageHandler(channelId, SnapshotReplyMessage.MSG_ID, this::uponSnapshotReplyMessage, this::uponMsgFail);
        registerMessageHandler(channelId, AddReplicaMessage.MSG_ID, this::uponAddReplicaMessage, this::uponMsgFail);
        registerMessageHandler(channelId, RemoveReplicaMessage.MSG_ID, this::uponRemoveReplicaMessage, this::uponMsgFail);

        /*--------------------- Register Request Handlers ----------------------------- */
        registerRequestHandler(OrderRequest.REQUEST_ID, this::uponOrderRequest);

        /*--------------------- Register Notification Handlers ----------------------------- */
        subscribeNotification(DecidedNotification.NOTIFICATION_ID, this::uponDecidedNotification);
        subscribeNotification(LeaderChangeNotification.NOTIFICATION_ID, this::uponLeaderChangeNotification);
        subscribeNotification(SnapshotInstalledNotification.NOTIFICATION_ID, this::uponSnapshotInstalledNotification);

        /*--------------------- Register Reply Handlers ----------------------------- */

        registerReplyHandler(CurrentSnapshotReply.REQUEST_ID, this::uponCurrentSnapshotReply);

        /*--------------------- Timer Handlers ----------------------------- */
        registerTimerHandler(RetryConnectionTimer.TIMER_ID, this::uponRetryConnection);
    }

    @Override
    public void init(Properties props) {
        //Inform the state machine protocol about the channel we created in the constructor
        triggerNotification(new ChannelReadyNotification(channelId, self));

        String host = props.getProperty("initial_membership");
        String[] hosts = host.split(",");
        List<Host> initialMembership = new LinkedList<>();
        for (String s : hosts) {
            String[] hostElements = s.split(":");
            Host h;
            try {
                h = new Host(InetAddress.getByName(hostElements[0]), Integer.parseInt(hostElements[1]));
            } catch (UnknownHostException e) {
                throw new AssertionError("Error parsing initial_membership", e);
            }
            initialMembership.add(h);
        }

        getRuntime().addShutdownHook(new Thread(() -> {
            if (state == State.ACTIVE && membership != null) {
                logger.info("Graceful shutdown detected. Notifying...");
                List<Host> targets = new LinkedList<>(membership);
                targets.stream()
                    .filter(h -> !h.equals(self))
                    .forEach(h -> sendMessage(new RemoveReplicaMessage(self), h));
                try {
                    Thread.sleep(500);
                } catch (InterruptedException ignored) {

                }
            }
        }));

        if (initialMembership.contains(self)) {
            state = State.ACTIVE;
            logger.info("Starting in ACTIVE as I am part of initial membership");
            //I'm part of the initial membership, so I'm assuming the system is bootstrapping
            membership = new LinkedList<>(initialMembership);
            membership.forEach(this::openConnection);
            triggerNotification(new JoinedNotification(membership, 0));
        } else {
            state = State.JOINING;
            logger.info("Starting in JOINING as I am not part of initial membership");
            Host randomNode = initialMembership.get(new Random().nextInt(initialMembership.size())); // gets random node from membership
            openConnection(randomNode);
            //You have to do something to join the system and know which instance you joined
            // (and copy the state of that instance)
        }

    }

    /*--------------------------------- Requests ---------------------------------------- */
    private void uponOrderRequest(OrderRequest request, short sourceProto) {
        logger.debug("Received request: " + request);
        if (state == State.JOINING) {
            //Do something smart (like buffering the requests)
        } else if (state == State.ACTIVE) {
            pendingOps.put(request.getOpId(), request.getOperation()); // always adds to pendingOps
            if (currLeader != null) {
                if (self.equals(currLeader)) {
                    sendRequest(new ProposeRequest(nextInstance++, request.getOpId(), request.getOperation()),
                        AgreementProtocol.PROTOCOL_ID);
                } else {
                    sendMessage(new ForwardMessage(request.getOpId(), request.getOperation()), currLeader);
                }
            }
            //Also do something starter, we don't want an infinite number of instances active
        	//Maybe you should modify what is it that you are proposing so that you remember that this
        	//operation was issued by the application (and not an internal operation, check the uponDecidedNotification)
        }
    }

    /*--------------------------------- Notifications ---------------------------------------- */
    private void uponDecidedNotification(DecidedNotification notification, short sourceProto) {
        if (notification.getInstance() < nextExecInstance) {
            return;
        }
        pendingExec.put(notification.getInstance(), notification);
        pendingOps.remove(notification.getOpId());
        logger.debug("Received notification: " + notification);
        while (pendingExec.containsKey(nextExecInstance)) { // if still contains previous instances
            DecidedNotification decided = pendingExec.remove(nextExecInstance); // removes that instance
            triggerNotification(new ClientRequestReply(decided.getOpId(), decided.getOperation())); // and notifies
            nextExecInstance++; // increments to do the same until reaches the current one
        }
        nextInstance = Math.max(nextInstance, notification.getInstance() + 1); // keeps nextInstance updated in case we become leader
    }
    
    private void uponSnapshotInstalledNotification(SnapshotInstalledNotification notification, short sourceProto) { // only called on Raft, when a follower is far behind the leaders log >= 1000 ops
        int snapshotIndex = notification.getLastIncludedIndex() + 1; 
        if (snapshotIndex > nextExecInstance) {
            nextExecInstance = snapshotIndex;
            pendingExec.keySet().removeIf(i -> i < nextExecInstance);
        }
        if (snapshotIndex > nextInstance) {
            nextInstance = snapshotIndex;
        }
    }

    private void uponLeaderChangeNotification(LeaderChangeNotification notification, short sourceProto) {
        currLeader = notification.getLeaderID();
        logger.info("Leader changed to {}", currLeader);

        if (self.equals(currLeader)) {
            // leader proposes all pending ops
            pendingOps.forEach((opId, op) ->
                sendRequest(new ProposeRequest(nextInstance++, opId, op), AgreementProtocol.PROTOCOL_ID));
        } else if (currLeader != null) {
            // non leader forwards all pending ops to the new leader
            pendingOps.forEach((opId, op) ->
                sendMessage(new ForwardMessage(opId, op), currLeader));
        }
    }

    /*--------------------------------- Messages ---------------------------------------- */
    private void uponForwardMessage(ForwardMessage msg, Host host, short destProto, int channelId) {
        pendingOps.put(msg.getOpId(), msg.getOperation()); // adds to the pending ops
        sendRequest(new ProposeRequest(nextInstance++, msg.getOpId(), msg.getOperation()), AgreementProtocol.PROTOCOL_ID); // sends the proposal
    }

    private void uponSnapshotRequestMessage(SnapshotRequestMessage msg, Host host, short destProto, int channelId) {
        toDeliverSnapshot = host;
        sendRequest(new CurrentSnapshotRequest(nextExecInstance), HashApp.PROTO_ID); // get current state of the HashApp
        membership.stream()
            .filter(h -> !h.equals(self)) // exlude me
            .forEach(h -> sendMessage(new AddReplicaMessage(host), h)); // notifies all the other memberhip members to add a new replica do their agreement protocol
        if (!membership.contains(host)) membership.add(host);
        openConnection(host);
        sendRequest(new AddReplicaRequest(nextInstance, host), AgreementProtocol.PROTOCOL_ID);
    }

    private void uponAddReplicaMessage(AddReplicaMessage msg, Host host, short destProto, int channelId) {
        if (membership != null && !membership.contains(msg.getReplica())) {
            membership.add(msg.getReplica());
            openConnection(msg.getReplica());
        }
        sendRequest(new AddReplicaRequest(nextInstance, msg.getReplica()), AgreementProtocol.PROTOCOL_ID);
    }

    private void uponRemoveReplicaMessage(RemoveReplicaMessage msg, Host host, short destProto, int channelId) {
        logger.info("Received RemoveReplicaMessage for {} from {}", msg.getReplica(), host);
        if (membership != null && membership.contains(msg.getReplica())) {
            membership.remove(msg.getReplica());
            closeConnection(msg.getReplica());
            logger.info("Removed replica {} from StateMachine membership. New membership: {}", msg.getReplica(), membership);
        }
        sendRequest(new RemoveReplicaRequest(nextInstance, msg.getReplica()), AgreementProtocol.PROTOCOL_ID);
    }

    private void uponCurrentSnapshotReply(CurrentSnapshotReply reply, short destProto) {
        pendingSnapshotReply = new SnapshotReplyMessage(reply.getInstance(), reply.getState(), membership);
        sendMessage(pendingSnapshotReply, toDeliverSnapshot); // tries to send snapshot reply, may fail if connection is down
    }

    private void uponSnapshotReplyMessage(SnapshotReplyMessage msg, Host host, short destProto, int channelId) {
        if (state != State.JOINING) {
            logger.info("Ignoring duplicate SnapshotReplyMessage because state is already ACTIVE");
            return;
        }
        sendRequest(new InstallSnapshotRequest(msg.getState()), HashApp.PROTO_ID); // update the HashApp state
        nextInstance = msg.getInstance(); // updates variables
        nextExecInstance = msg.getInstance();
        state = State.ACTIVE;
        membership = new LinkedList<>(msg.getMembership());
        if (!membership.contains(self)) {
            membership.add(self);
        }
        msg.getMembership().forEach(this::openConnection); // opens connection to all new membership hosts

        triggerNotification(new JoinedNotification(membership, msg.getInstance()));
    }

    private void uponMsgFail(ProtoMessage msg, Host host, short destProto, Throwable throwable, int channelId) {
        //If a message fails to be sent, for whatever reason, log the message and the reason
        logger.error("Message {} to {} failed, reason: {}", msg, host, throwable);
    }

    /* --------------------------------- TCPChannel Events ---------------------------- */
    private void uponOutConnectionUp(OutConnectionUp event, int channelId) {
        attemptConnection.remove(event.getNode());
        if (state == State.JOINING) { // only send a snapshot request if is not active node
            sendMessage(new SnapshotRequestMessage(), event.getNode());
        }
        if (pendingSnapshotReply != null && event.getNode().equals(toDeliverSnapshot)) {
            sendMessage(pendingSnapshotReply, toDeliverSnapshot);
            pendingSnapshotReply = null;
        }
        logger.info("Connection to {} is up", event.getNode());
    }

    private void uponOutConnectionDown(OutConnectionDown event, int channelId) {
        logger.debug("Connection to {} is down, cause {}", event.getNode(), event.getCause());
    }

    private void uponOutConnectionFailed(OutConnectionFailed<ProtoMessage> event, int channelId) {
        logger.debug("Connection to {} failed, cause: {}", event.getNode(), event.getCause());
        if(membership != null && membership.contains(event.getNode())) { // in cases its state is JOINING, membership is null
            int connRetries = attemptConnection.getOrDefault(event.getNode(), 0);
            if (connRetries < 5) {
                setupTimer(new RetryConnectionTimer(event.getNode()), 1000);
            } else {
                attemptConnection.remove(event.getNode());
            }
        }          
    }

    private void uponRetryConnection(RetryConnectionTimer timer, long timerId) {
    if (membership.contains(timer.getNode())) {
        int retries = attemptConnection.getOrDefault(timer.getNode(), 0);
        if (retries < 5) {
            attemptConnection.put(timer.getNode(), retries + 1);
            openConnection(timer.getNode());
        }
    }
}

    private void uponInConnectionUp(InConnectionUp event, int channelId) {
        logger.trace("Connection from {} is up", event.getNode());
        
    }

    private void uponInConnectionDown(InConnectionDown event, int channelId) {
        logger.trace("Connection from {} is down, cause: {}", event.getNode(), event.getCause());
    }

}
