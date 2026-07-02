package protocols.agreement.timers;

import pt.unl.fct.di.novasys.babel.generic.ProtoTimer;

public class ElectionTimer extends ProtoTimer {

    public static final short TIMER_ID = 141;

    public ElectionTimer() {
        super(TIMER_ID);
    }

    @Override
    public ProtoTimer clone() {
        return new ElectionTimer();
    }
}
