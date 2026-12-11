package tpf;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

public final class Recovery {

    public static final class ManifestoCandidato {
        public final String replica;
        public final long versao;
        public final String chunkId;
        public final int versaoChave;
        public final String saltB64;
        public final String nonceB64;
        public final String dadosB64;

        public ManifestoCandidato(String replica, long versao, String chunkId, int versaoChave,
                                  String saltB64, String nonceB64, String dadosB64) {
            this.replica = replica; this.versao = versao; this.chunkId = chunkId;
            this.versaoChave = versaoChave; this.saltB64 = saltB64; this.nonceB64 = nonceB64; this.dadosB64 = dadosB64;
        }
    }

    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final ChunkCrypto crypto;
    private final PubSubHub hub;
    private final Path logFile;
    private final BiConsumer<String, String> logger;

    private final ConcurrentHashMap<String, CompletableFuture<String[]>> dataFutures = new ConcurrentHashMap<>();
    private final List<ManifestoCandidato> receivedManifestos = Collections.synchronizedList(new ArrayList<>());
    private volatile boolean collectingManifestos = false;

    public Recovery(Catalog catalog, ReplicaRegistry registry, ChunkCrypto crypto,
                    PubSubHub hub, Path logFile, BiConsumer<String, String> logger) {
        this.catalog = catalog;
        this.registry = registry;
        this.crypto = crypto;
        this.hub = hub;
        this.logFile = logFile;
        this.logger = logger;
    }

    public boolean isCollectingManifestos() { return collectingManifestos; }

    public void onDataResposta(String[] p) {
        if (p.length < 8) return;
        CompletableFuture<String[]> fut = dataFutures.remove(p[2]);
        if (fut != null) fut.complete(p);
    }

    public void onManifestoResposta(String authReplica, String[] p) {
        if (!collectingManifestos || p.length < 7) return;
        receivedManifestos.add(new ManifestoCandidato(
                authReplica, Long.parseLong(p[1]), p[2], Integer.parseInt(p[3]), p[4], p[5], p[6]));
    }

    public byte[] pedirChunkBytes(String chunkId) {
        Catalog.EntradaCatalogo e = catalog.get(chunkId);
        if (e == null) return null;

        List<String> candidates = catalog.replicasNaoMortas(chunkId, registry);
        candidates.sort(Comparator.comparingLong(rId -> {
            ReplicaRegistry.ReplicaInfo info = registry.get(rId);
            return info == null ? Long.MAX_VALUE : info.monitor.getResponseTimeMs();
        }));

        for (String repId : candidates) {
            String pedido = "fetch-" + UUID.randomUUID().toString().substring(0, 8);
            CompletableFuture<String[]> fut = new CompletableFuture<>();
            dataFutures.put(pedido, fut);
            hub.publish(Wire.topicReplica(repId), Wire.encodeFetch(pedido, chunkId));

            try {
                String[] resp = fut.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                byte[] dados = Wire.unb64(resp[7]);
                if (Wire.sha256Hex(dados).equalsIgnoreCase(chunkId)) return dados;
                logger.accept("INTEGRIDADE", chunkId + ";" + repId);
            } catch (TimeoutException te) {
                dataFutures.remove(pedido);
            } catch (Exception ex) {
                dataFutures.remove(pedido);
                logger.accept("INTEGRIDADE", chunkId + ";" + repId);
            }
        }
        return null;
    }

    public byte[] pedirChunk(String chunkId, List<String> usadasOut, List<String> falhasOut) {
        Catalog.EntradaCatalogo e = catalog.get(chunkId);
        if (e == null) return null;

        List<String> candidates = catalog.replicasNaoMortas(chunkId, registry);
        candidates.sort(Comparator.comparingLong(rId -> {
            ReplicaRegistry.ReplicaInfo info = registry.get(rId);
            return info == null ? Long.MAX_VALUE : info.monitor.getResponseTimeMs();
        }));

        for (String repId : candidates) {
            String pedido = "fetch-" + UUID.randomUUID().toString().substring(0, 8);
            CompletableFuture<String[]> fut = new CompletableFuture<>();
            dataFutures.put(pedido, fut);
            hub.publish(Wire.topicReplica(repId), Wire.encodeFetch(pedido, chunkId));

            try {
                String[] resp = fut.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                int keyVer = Integer.parseInt(resp[4]);
                byte[] salt = Wire.unb64(resp[5]);
                byte[] nonce = Wire.unb64(resp[6]);
                byte[] ct = Wire.unb64(resp[7]);

                byte[] aad = ChunkCrypto.aadChunk(keyVer, e.lsnDe, e.lsnAte);
                byte[] plain = crypto.open(chunkId, keyVer, salt, nonce, ct, aad);

                if (usadasOut != null && !usadasOut.contains(repId)) usadasOut.add(repId);
                return plain;
            } catch (TimeoutException te) {
                dataFutures.remove(pedido);
            } catch (Exception ex) {
                dataFutures.remove(pedido);
                logger.accept("INTEGRIDADE", chunkId + ";" + repId);
                if (falhasOut != null) falhasOut.add(chunkId.substring(0, 8) + "@" + repId);
            }
        }
        return null;
    }

    public List<Chunk.LogEntry> recuperar(long lsnDe, long lsnAte) {
        return recuperar(lsnDe, lsnAte, null, null, null);
    }

    public List<Chunk.LogEntry> recuperar(long lsnDe, long lsnAte,
                                          List<String> usadasOut, List<String> falhasOut, List<String> emFaltaOut) {
        List<Catalog.EntradaCatalogo> chunks = catalog.chunksEntre(lsnDe, lsnAte);
        List<Chunk.LogEntry> out = new ArrayList<>();

        for (Catalog.EntradaCatalogo e : chunks) {
            byte[] plain = pedirChunk(e.chunkId, usadasOut, falhasOut);
            if (plain == null) {
                logger.accept("ERRO", "Chunk irrecuperável " + e.chunkId + " LSN " + e.lsnDe + ".." + e.lsnAte);
                if (emFaltaOut != null) emFaltaOut.add(e.lsnDe + ".." + e.lsnAte);
                continue;
            }
            for (Chunk.LogEntry le : Chunk.unpack(plain)) {
                if (le.lsn >= lsnDe && le.lsn <= lsnAte) out.add(le);
            }
        }
        out.sort(Comparator.comparingLong(a -> a.lsn));
        return out;
    }

    public void recuperarTudo(AtomicLong nextLsn) throws Exception {
        logger.accept("RECUPERACAO_TOTAL", "iniciada");
        receivedManifestos.clear();
        collectingManifestos = true;

        String pedMan = "man-" + UUID.randomUUID().toString().substring(0, 8);
        long start = System.currentTimeMillis();
        while (System.currentTimeMillis() - start < Wire.ESPERA_MANIFESTO_MS) {
            hub.publish(Wire.TOPICO_CTL, Wire.encodeManifestoPedido(pedMan));
            Thread.sleep(1000L);
        }
        collectingManifestos = false;

        byte[] bestPlain = null;
        long bestVersion = -1L;

        synchronized (receivedManifestos) {
            for (ManifestoCandidato mc : receivedManifestos) {
                try {
                    byte[] ct = Wire.unb64(mc.dadosB64);
                    byte[] aad = ChunkCrypto.aadManifesto(mc.versaoChave, mc.versao);
                    byte[] plain = crypto.open(mc.chunkId, mc.versaoChave, Wire.unb64(mc.saltB64), Wire.unb64(mc.nonceB64), ct, aad);

                    if (Wire.FALHA_5) {
                        bestPlain = plain;
                        bestVersion = mc.versao;
                        logger.accept("FALHA5", "Manifesto aceite v" + mc.versao + " de " + mc.replica);
                        break;
                    }
                    if (mc.versao > bestVersion) {
                        bestVersion = mc.versao;
                        bestPlain = plain;
                    }
                } catch (Exception e) {
                    logger.accept("MANIFESTO_INVALIDO", mc.replica + " v=" + mc.versao);
                }
            }
        }

        if (bestPlain != null) {
            catalog.deManifesto(bestPlain);
            catalog.definirVersaoMinima(bestVersion);
            logger.accept("MANIFESTO_RECUPERADO", "v" + bestVersion);
        } else {
            catalog.saveAtomic();
        }

        String pedInv = "inv-" + UUID.randomUUID().toString().substring(0, 8);
        hub.publish(Wire.TOPICO_CTL, Wire.encodeInventarioPedido(pedInv));
        for (ReplicaRegistry.ReplicaInfo r : registry.all()) {
            if ("VIVA".equals(r.monitor.getState())) {
                hub.publish(Wire.topicReplica(r.id), Wire.encodeInventarioPedido(pedInv));
            }
        }
        Thread.sleep(2500L);

        List<Catalog.EntradaCatalogo> entries = catalog.all();
        entries.sort(Comparator.comparingLong(e -> e.lsnDe));

        List<Chunk.LogEntry> recoveredEntries = new ArrayList<>();
        for (Catalog.EntradaCatalogo e : entries) {
            byte[] plain = pedirChunk(e.chunkId, null, null);
            if (plain != null) {
                recoveredEntries.addAll(Chunk.unpack(plain));
            } else {
                logger.accept("ERRO", "Chunk perdido na recuperação total: " + e.chunkId);
            }
        }
        recoveredEntries.sort(Comparator.comparingLong(a -> a.lsn));

        StringBuilder sb = new StringBuilder();
        for (Chunk.LogEntry le : recoveredEntries) sb.append(le.toLogLine()).append('\n');
        Path tmpLog = logFile.resolveSibling("registos.log.tmp");
        try (FileChannel fc = FileChannel.open(tmpLog,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            fc.write(ByteBuffer.wrap(sb.toString().getBytes(StandardCharsets.UTF_8)));
            fc.force(true);
        }
        Files.move(tmpLog, logFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        catalog.saveAtomic();

        long lsnDe = recoveredEntries.isEmpty() ? 0L : recoveredEntries.get(0).lsn;
        long lsnAte = recoveredEntries.isEmpty() ? 0L : recoveredEntries.get(recoveredEntries.size() - 1).lsn;
        long lastLsn = Math.max(lsnAte, catalog.maiorLsn());
        nextLsn.set(lastLsn + 1L);

        logger.accept("RECUPERADO", lsnDe + ";" + lsnAte + ";" + recoveredEntries.size());
    }
}