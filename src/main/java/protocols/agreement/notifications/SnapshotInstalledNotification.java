package protocols.agreement.notifications;

import pt.unl.fct.di.novasys.babel.generic.ProtoNotification;

public class SnapshotInstalledNotification extends ProtoNotification {

    public static final short NOTIFICATION_ID = 104;

    private final int lastIncludedIndex;

    public SnapshotInstalledNotification(int lastIncludedIndex) {
        super(NOTIFICATION_ID);
        this.lastIncludedIndex = lastIncludedIndex;
    }

    public int getLastIncludedIndex() {
        return lastIncludedIndex;
    }

    @Override
    public String toString() {
        return "SnapshotInstalledNotification{" +
                "lastIncludedIndex=" + lastIncludedIndex +
                '}';
    }
}
