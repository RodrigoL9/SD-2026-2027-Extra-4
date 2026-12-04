package tpf;

public final class HeartbeatMonitor {

    private String state = "VIVA";
    private long lastHbMs = System.currentTimeMillis();
    private long lastIntervalMs = Wire.PERIODO_HB_MS;
    private boolean wasDead = false;

    public synchronized void beat(long nowMs) {
        if (lastHbMs > 0) {
            lastIntervalMs = Math.max(1L, nowMs - lastHbMs);
        }
        lastHbMs = nowMs;
        state = "VIVA";
    }

    public synchronized void markAlive(long nowMs) {
        lastHbMs = nowMs;
        state = "VIVA";
    }

    public synchronized void forceDead() {
        state = "MORTA";
        wasDead = true;
    }

    public synchronized boolean consumeWasDead() {
        boolean prev = wasDead;
        wasDead = false;
        return prev;
    }

    public synchronized String updateState(long nowMs) {
        long delta = nowMs - lastHbMs;
        if (delta > Wire.MORTA_MS && !"MORTA".equals(state)) {
            state = "MORTA";
            wasDead = true;
            return "MORTA";
        }
        if (delta > Wire.SUSPEITA_MS && "VIVA".equals(state)) {
            state = "SUSPEITA";
            return "SUSPEITA";
        }
        return null;
    }

    public synchronized String getState() {
        return state;
    }

    public synchronized long getResponseTimeMs() {
        return lastIntervalMs;
    }
}