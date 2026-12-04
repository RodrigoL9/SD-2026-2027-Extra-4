package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.function.BiConsumer;

public final class ReplicaRegistry {

    public static final class ReplicaInfo {
        public final String id;
        public final String chavePublicaB64;
        public long usedBytes;
        public long reservedBytes;
        public long quota;
        public long versaoManifesto;
        public final HeartbeatMonitor monitor = new HeartbeatMonitor();

        public ReplicaInfo(String id, String chavePublicaB64, long quota) {
            this.id = id;
            this.chavePublicaB64 = chavePublicaB64;
            this.quota = quota;
        }

        public long freeBytes() {
            return Math.max(0L, quota - usedBytes - reservedBytes);
        }
    }

    private final Path repFile;
    private final Map<String, ReplicaInfo> replicas = new LinkedHashMap<>();

    public ReplicaRegistry(Path baseDir) throws IOException {
        this.repFile = baseDir.resolve("replicas.txt");
        load();
    }

    private synchronized void load() throws IOException {
        if (!Files.exists(repFile)) return;
        for (String line : Files.readAllLines(repFile, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] p = line.split(";", -1);
            if (p.length >= 2) {
                long q = p.length >= 3 ? Long.parseLong(p[2]) : 0L;
                ReplicaInfo r = new ReplicaInfo(p[0], p[1], q);
                r.monitor.forceDead();
                replicas.put(r.id, r);
            }
        }
    }

    private synchronized void saveAtomic() {
        try {
            List<String> lines = new ArrayList<>(replicas.size());
            for (ReplicaInfo r : replicas.values()) lines.add(r.id + ";" + r.chavePublicaB64 + ";" + r.quota);
            Path tmp = repFile.resolveSibling("replicas.txt.tmp");
            Files.write(tmp, lines, StandardCharsets.UTF_8);
            Files.move(tmp, repFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            System.err.println("Erro ao gravar replicas.txt: " + e.getMessage());
        }
    }

    public synchronized void registarReplica(String id, String pubB64) {
        replicas.put(id, new ReplicaInfo(id, pubB64, 0L));
        saveAtomic();
    }

    public synchronized boolean existe(String id) { return replicas.containsKey(id); }

    public synchronized String getChavePublica(String id) {
        ReplicaInfo r = replicas.get(id);
        return r == null ? null : r.chavePublicaB64;
    }

    public synchronized void onAutenticada(String id, BiConsumer<String, String> logger) {
        ReplicaInfo r = replicas.get(id);
        if (r != null) {
            r.monitor.markAlive(System.currentTimeMillis());
        }
    }

    public synchronized void onHeartbeat(String id, long usados, long quota, long versaoManifesto, BiConsumer<String, String> logger) {
        ReplicaInfo r = replicas.get(id);
        if (r == null) return;
        r.monitor.beat(System.currentTimeMillis());
        r.usedBytes = usados;
        r.versaoManifesto = versaoManifesto;
        if (r.quota != quota) {
            r.quota = quota;
            saveAtomic();
        }
    }

    public synchronized void atualizarEstados(long nowMs, BiConsumer<String, String> logger) {
        for (ReplicaInfo r : replicas.values()) {
            String transicao = r.monitor.updateState(nowMs);
            if ("MORTA".equals(transicao)) {
                r.reservedBytes = 0L;
                logger.accept("MORTA", r.id);
            } else if ("SUSPEITA".equals(transicao)) {
                logger.accept("SUSPEITA", r.id);
            }
        }
    }

    public synchronized List<String> reserveAndChoose(String chunkId, long size, int count,
                                                      Set<String> exclude, Placement placement) {
        List<Placement.Candidate> alive = new ArrayList<>();
        for (ReplicaInfo r : replicas.values()) {
            if ("VIVA".equals(r.monitor.getState())) {
                alive.add(new Placement.Candidate(r.id, r.freeBytes()));
            }
        }
        List<String> chosen = placement.choose(chunkId, size, count, alive, exclude);
        if (!Wire.FALHA_1) {
            for (String id : chosen) {
                ReplicaInfo r = replicas.get(id);
                if (r != null) r.reservedBytes += size;
            }
        }
        return chosen;
    }

    public synchronized void confirmarReserva(String chunkId, String repId, long size) {
        ReplicaInfo r = replicas.get(repId);
        if (r != null) {
            r.reservedBytes = Math.max(0L, r.reservedBytes - size);
            r.usedBytes += size;
        }
    }

    public synchronized void libertar(String chunkId, String repId, long size) {
        ReplicaInfo r = replicas.get(repId);
        if (r != null) {
            r.reservedBytes = Math.max(0L, r.reservedBytes - size);
        }
    }

    public synchronized ReplicaInfo get(String id) { return replicas.get(id); }

    public synchronized List<ReplicaInfo> all() { return new ArrayList<>(replicas.values()); }

    public synchronized boolean removeReplica(String id) {
        boolean rem = replicas.remove(id) != null;
        if (rem) saveAtomic();
        return rem;
    }
}