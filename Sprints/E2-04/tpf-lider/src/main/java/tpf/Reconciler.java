package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

public final class Reconciler {

    public interface RepairSender {
        void sendRepairStore(Catalog.EntradaCatalogo entry, String destReplicaId, byte[] ciphertext);
    }

    public static final class DesafioPosse {
        public final String chunkId;
        public final int inicio;
        public final int comprimento;
        public final String nonceB64;
        public final String esperado;

        public DesafioPosse(String chunkId, int inicio, int comprimento, String nonceB64, String esperado) {
            this.chunkId = chunkId;
            this.inicio = inicio;
            this.comprimento = comprimento;
            this.nonceB64 = nonceB64;
            this.esperado = esperado;
        }

        public String toLine() {
            return chunkId + ";" + inicio + ";" + comprimento + ";" + nonceB64 + ";" + esperado;
        }

        public static DesafioPosse fromLine(String line) {
            String[] p = line.split(";", -1);
            if (p.length < 5) return null;
            return new DesafioPosse(p[0], Integer.parseInt(p[1]), Integer.parseInt(p[2]), p[3], p[4]);
        }
    }

    private static final class PossePendente {
        final String replica;
        final String chunkId;
        final String esperado;
        PossePendente(String replica, String chunkId, String esperado) {
            this.replica = replica;
            this.chunkId = chunkId;
            this.esperado = esperado;
        }
    }

    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final ChunkCrypto crypto;
    private final Placement placement;
    private final PubSubHub hub;
    private final Path sealedDir;
    private final Path desafiosFile;
    private final BiConsumer<String, String> logger;

    private volatile RepairSender repairSender;
    private volatile Recovery recovery;

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private final ConcurrentHashMap<String, PossePendente> possesPendentes = new ConcurrentHashMap<>();
    private final AtomicInteger reparacoesEmCurso = new AtomicInteger(0);
    private final SecureRandom rng = new SecureRandom();
    private volatile long lastManifestoMs = 0L;

    public Reconciler(Catalog catalog, ReplicaRegistry registry, ChunkCrypto crypto,
                      Placement placement, PubSubHub hub, Path baseDir,
                      BiConsumer<String, String> logger) {
        this.catalog = catalog;
        this.registry = registry;
        this.crypto = crypto;
        this.placement = placement;
        this.hub = hub;
        this.sealedDir = baseDir.resolve("selados");
        this.desafiosFile = baseDir.resolve("desafios.txt");
        this.logger = logger;
    }

    public void setDependencias(RepairSender repairSender, Recovery recovery) {
        this.repairSender = repairSender;
        this.recovery = recovery;
    }

    public int getReparacoesEmCurso() { return Math.max(0, reparacoesEmCurso.get()); }
    public void incReparacoes() { reparacoesEmCurso.incrementAndGet(); }
    public void decReparacoes() { reparacoesEmCurso.updateAndGet(v -> Math.max(0, v - 1)); }

    public void start() {
        scheduler.scheduleAtFixedRate(() -> {
            try {
                ronda();
            } catch (Exception e) {
                logger.accept("ERRO", "Reconciler: " + e.getMessage());
            }
        }, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    public synchronized void gerarDesafios(String chunkId, byte[] ciphertext) throws IOException {
        List<String> lines = new ArrayList<>(Wire.DESAFIOS_POR_CHUNK);
        int comp = Math.min(Wire.DESAFIO_BYTES, ciphertext.length);
        int maxStart = Math.max(0, ciphertext.length - comp);

        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int inicio = maxStart == 0 ? 0 : rng.nextInt(maxStart + 1);
            byte[] nonce = new byte[16];
            rng.nextBytes(nonce);
            byte[] slice = Arrays.copyOfRange(ciphertext, inicio, inicio + comp);
            String esperado = Wire.sha256ConcatHex(nonce, slice);
            lines.add(new DesafioPosse(chunkId, inicio, comp, Wire.b64(nonce), esperado).toLine());
        }
        Files.write(desafiosFile, lines, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private synchronized DesafioPosse consumirDesafio(String chunkId) throws IOException {
        if (!Files.exists(desafiosFile)) return null;
        List<String> all = Files.readAllLines(desafiosFile, StandardCharsets.UTF_8);
        List<String> rest = new ArrayList<>(all.size());
        DesafioPosse chosen = null;

        for (String line : all) {
            if (line.isBlank()) continue;
            if (chosen == null && line.startsWith(chunkId + ";")) {
                DesafioPosse d = DesafioPosse.fromLine(line);
                if (d != null) { chosen = d; continue; }
            }
            rest.add(line);
        }
        if (chosen != null) {
            Path tmp = desafiosFile.resolveSibling("desafios.txt.tmp");
            Files.write(tmp, rest, StandardCharsets.UTF_8);
            Files.move(tmp, desafiosFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        }
        return chosen;
    }

    public void ronda() throws Exception {
        repararSubreplicados();
        removerExcesso();
        desafiarPosse();
        publicarManifesto();
    }

    private static final class SubItem {
        final Catalog.EntradaCatalogo entry;
        final int copies;
        SubItem(Catalog.EntradaCatalogo entry, int copies) { this.entry = entry; this.copies = copies; }
    }

    public void repararSubreplicados() {
        int rTarget = Wire.R;
        PriorityQueue<SubItem> pq = new PriorityQueue<>(Comparator.comparingInt(a -> a.copies));

        for (Catalog.EntradaCatalogo e : catalog.all()) {
            int c = catalog.copiasNaoMortas(e.chunkId, registry);
            if (c < rTarget) {
                logger.accept("SUBREPLICADO", e.chunkId + " " + c + "/" + rTarget);
                pq.add(new SubItem(e, c));
            }
        }

        int repairedCount = 0;
        while (!pq.isEmpty() && repairedCount < Wire.REPARACOES_POR_RONDA) {
            SubItem item = pq.poll();
            Catalog.EntradaCatalogo e = item.entry;
            int needed = rTarget - item.copies;
            if (needed <= 0) continue;

            List<String> targets = registry.reserveAndChoose(e.chunkId, e.tamanho, needed, e.replicas, placement);
            if (targets.isEmpty()) continue;

            byte[] ct = obterBytesChunk(e.chunkId);
            if (ct == null) {
                for (String t : targets) registry.libertar(e.chunkId, t, e.tamanho);
                continue;
            }

            String origem = e.replicas.isEmpty() ? "selados" : e.replicas.iterator().next();
            for (String dest : targets) {
                if (repairSender != null) {
                    incReparacoes();
                    repairSender.sendRepairStore(e, dest, ct);
                    logger.accept("REPARACAO", e.chunkId + ";" + origem + ";" + dest);
                } else {
                    registry.libertar(e.chunkId, dest, e.tamanho);
                }
            }
            repairedCount++;
        }
    }

    private byte[] obterBytesChunk(String chunkId) {
        try {
            Path p = sealedDir.resolve(chunkId + ".bin");
            if (Files.exists(p)) {
                String[] parts = Files.readString(p, StandardCharsets.UTF_8).split(";", 4);
                byte[] ct = Wire.unb64(parts.length == 4 ? parts[3] : parts[0]);
                if (Wire.sha256Hex(ct).equalsIgnoreCase(chunkId)) {
                    return ct;
                }
            }
        } catch (Exception ignored) {}
        return recovery != null ? recovery.pedirChunkBytes(chunkId) : null;
    }

    public void removerExcesso() throws IOException {
        int rTarget = Wire.R;
        for (Catalog.EntradaCatalogo e : catalog.all()) {
            List<String> nonDead = catalog.replicasNaoMortas(e.chunkId, registry);
            if (nonDead.size() <= rTarget) continue;

            logger.accept("EXCESSO", e.chunkId + " " + nonDead.size() + "/" + rTarget);
            List<ReplicaRegistry.ReplicaInfo> infos = new ArrayList<>();
            for (String rId : nonDead) {
                ReplicaRegistry.ReplicaInfo info = registry.get(rId);
                if (info != null) infos.add(info);
            }
            // Remover das réplicas com menos espaço livre primeiro
            infos.sort(Comparator.comparingLong(ReplicaRegistry.ReplicaInfo::freeBytes));

            int toRemove = infos.size() - rTarget;
            for (int i = 0; i < toRemove; i++) {
                ReplicaRegistry.ReplicaInfo victim = infos.get(i);
                hub.publish(Wire.topicReplica(victim.id), Wire.encodeDelete(e.chunkId));
                catalog.removerReplica(e.chunkId, victim.id);
                logger.accept("REMOVIDO", e.chunkId + " " + victim.id);
            }
        }
    }

    public void desafiarPosse() {
        List<Catalog.EntradaCatalogo> all = catalog.all();
        if (all.isEmpty()) return;
        Collections.shuffle(all, rng);

        for (Catalog.EntradaCatalogo e : all) {
            List<String> alive = new ArrayList<>();
            for (String rId : e.replicas) {
                ReplicaRegistry.ReplicaInfo info = registry.get(rId);
                if (info != null && "VIVA".equals(info.monitor.getState())) alive.add(rId);
            }
            if (alive.isEmpty()) continue;

            try {
                DesafioPosse d = consumirDesafio(e.chunkId);
                if (d == null) continue;

                String targetRep = alive.get(rng.nextInt(alive.size()));
                String pedido = "posse-" + UUID.randomUUID().toString().substring(0, 8);
                possesPendentes.put(pedido, new PossePendente(targetRep, e.chunkId, d.esperado));

                hub.publish(Wire.topicReplica(targetRep),
                        Wire.encodePossePedido(pedido, e.chunkId, d.inicio, d.comprimento, d.nonceB64));
                scheduler.schedule(() -> onPosseTimeout(pedido), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                return;
            } catch (IOException ignored) {}
        }
    }

    private void onPosseTimeout(String pedido) {
        PossePendente p = possesPendentes.remove(pedido);
        if (p != null) {
            logger.accept("POSSE_FALHOU", p.replica + " " + p.chunkId + " timeout");
            try { catalog.removerReplica(p.chunkId, p.replica); } catch (IOException ignored) {}
        }
    }

    public void onPosseResposta(String replica, String pedido, String digest) {
        PossePendente p = possesPendentes.remove(pedido);
        if (p == null) return;
        if (!p.replica.equals(replica) || !p.esperado.equalsIgnoreCase(digest)) {
            logger.accept("POSSE_FALHOU", replica + " " + p.chunkId + " hash-invalido");
            try { catalog.removerReplica(p.chunkId, replica); } catch (IOException ignored) {}
        }
    }

    public synchronized void publicarManifesto() throws Exception {
        long now = System.currentTimeMillis();
        boolean changed = catalog.consumirAlterado();
        if (!changed && (now - lastManifestoMs < Wire.MANIFESTO_MS)) return;

        long ver = catalog.proximaVersaoManifesto();
        byte[] plain = catalog.paraManifesto();
        byte[] aad = ChunkCrypto.aadManifesto(crypto.getCurrentKeyVersion(), ver);
        ChunkCrypto.Sealed sealed = crypto.seal(plain, aad);

        String msg = Wire.encodeManifesto(
                ver, sealed.id, sealed.keyVersion, Wire.b64(sealed.salt), Wire.b64(sealed.nonce), Wire.b64(sealed.ciphertext));
        for (ReplicaRegistry.ReplicaInfo r : registry.all()) {
            if ("VIVA".equals(r.monitor.getState())) {
                hub.publish(Wire.topicReplica(r.id), msg);
            }
        }
        lastManifestoMs = now;
        logger.accept("MANIFESTO", String.valueOf(ver));
    }

    public void onInventario(String replica, List<String> chunkIds) {
        if (recovery != null && recovery.isCollectingManifestos()) {
            return;
        }
        ReplicaRegistry.ReplicaInfo info = registry.get(replica);
        if (info != null && info.monitor.consumeWasDead()) {
            logger.accept("REGRESSO", replica);
        }
        for (String cid : chunkIds) {
            if (cid == null || cid.isBlank()) continue;
            if (catalog.contem(cid)) {
                try { catalog.adicionarReplica(cid, replica); } catch (IOException ignored) {}
            } else {
                hub.publish(Wire.topicReplica(replica), Wire.encodeDelete(cid));
                logger.accept("REMOVIDO", replica + " " + cid + " desconhecido");
            }
        }
    }
}