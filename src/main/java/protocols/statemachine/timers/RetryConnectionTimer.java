package protocols.statemachine.timers;


import pt.unl.fct.di.novasys.babel.generic.ProtoTimer;
import pt.unl.fct.di.novasys.network.data.Host;

public class RetryConnectionTimer extends ProtoTimer {

    public static final short TIMER_ID = 201;

    private final Host node;

    public RetryConnectionTimer(Host node) {
        super(TIMER_ID);
        this.node = node;
    }

    public Host getNode() {
        return node;
    }

    @Override
    public ProtoTimer clone() {
        return this;
    }
}