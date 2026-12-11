package tpf;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.*;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public final class ReplicaService implements WebSocket.Listener {

    private final String id;
    private final URI serverUri;
    private final long quotaBytes;
    private String registrationToken;

    private final Path dataDir;
    private final Path eventsFile;
    private final Path manifestoFile;
    private final KeyPair keyPair;

    private final AtomicLong usedBytes = new AtomicLong(0L);
    private final AtomicLong versaoManifesto = new AtomicLong(0L);
    private volatile WebSocket webSocket;
    private final StringBuilder rxBuffer = new StringBuilder();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private final AtomicBoolean reconnectScheduled = new AtomicBoolean(false);
    private long backoffMs = Wire.BACKOFF_MIN_MS;

    public ReplicaService(String id, String url, long quotaBytes, String token) throws Exception {
        this.id = id;
        this.serverUri = URI.create(url);
        this.quotaBytes = quotaBytes;
        this.registrationToken = token;

        this.dataDir = Path.of("dados-" + id);
        Files.createDirectories(dataDir);
        this.eventsFile = Path.of("eventos-" + id + ".txt");
        this.manifestoFile = dataDir.resolve("manifesto.bin");

        this.keyPair = loadOrGenerateKeys(dataDir.resolve("chave.priv"), dataDir.resolve("chave.pub"));
        loadManifestoVersion();
        recalculateUsedBytes();
    }

    private KeyPair loadOrGenerateKeys(Path privFile, Path pubFile) throws Exception {
        KeyFactory kf = KeyFactory.getInstance("Ed25519");
        if (Files.exists(privFile) && Files.exists(pubFile)) {
            PrivateKey priv = kf.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(privFile)));
            PublicKey pub = kf.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(pubFile)));
            return new KeyPair(pub, priv);
        }
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("Ed25519");
        KeyPair kp = kpg.generateKeyPair();
        Files.write(privFile, kp.getPrivate().getEncoded());
        Files.write(pubFile, kp.getPublic().getEncoded());
        restrictOwnerOnly(privFile);
        return kp;
    }

    private static void restrictOwnerOnly(Path file) {
        try {
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException | IOException ignored) {
            File f = file.toFile();
            f.setReadable(false, false);
            f.setReadable(true, true);
            f.setWritable(false, false);
            f.setWritable(true, true);
        }
    }

    private void loadManifestoVersion() {
        if (!Files.exists(manifestoFile)) return;
        try {
            String line = Files.readString(manifestoFile, StandardCharsets.UTF_8).trim();
            String[] p = Wire.decode(line);
            if ("MANIFESTO".equals(p[0]) && p.length >= 2) {
                versaoManifesto.set(Long.parseLong(p[1]));
            }
        } catch (Exception ignored) {}
    }

    private void recalculateUsedBytes() throws IOException {
        long sum = 0L;
        try (var stream = Files.list(dataDir)) {
            for (Path p : stream.toList()) {
                String name = p.getFileName().toString();
                if (name.endsWith(".bin") && !name.equals("manifesto.bin") && !name.endsWith(".tmp")) {
                    sum += Files.size(p);
                }
            }
        }
        usedBytes.set(sum);
    }

    private synchronized void logEvent(String evento, String detalhe) {
        String line = System.currentTimeMillis() + ";" + evento + (detalhe == null || detalhe.isBlank() ? "" : ";" + detalhe) + "\n";
        try {
            Files.writeString(eventsFile, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException ignored) {}
    }

    public void start() {
        connect();
        scheduler.scheduleAtFixedRate(this::sendHeartbeat, Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    private void connect() {
        reconnectScheduled.set(false);
        HttpClient.newHttpClient()
                .newWebSocketBuilder()
                .buildAsync(serverUri, this)
                .whenComplete((ws, err) -> {
                    if (err != null) {
                        logEvent("ERRO", "Falha na ligação: " + err.getMessage());
                        scheduleReconnect();
                    } else {
                        this.webSocket = ws;
                        if (registrationToken != null && !registrationToken.isBlank()) {
                            String pubB64 = Wire.b64(keyPair.getPublic().getEncoded());
                            ws.sendText(Wire.encodeOlaPrimeiro(id, pubB64, registrationToken), true);
                            this.registrationToken = null;
                        } else {
                            ws.sendText(Wire.encodeOla(id), true);
                        }
                    }
                });
    }

    private void scheduleReconnect() {
        if (!reconnectScheduled.compareAndSet(false, true)) return;
        long wait = backoffMs;
        backoffMs = Math.min(Wire.BACKOFF_MAX_MS, backoffMs * 2);
        logEvent("RELIGAR " + wait, "");
        scheduler.schedule(this::connect, wait, TimeUnit.MILLISECONDS);
    }

    @Override
    public void onOpen(WebSocket webSocket) {
        webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        rxBuffer.append(data);
        if (last) {
            String msg = rxBuffer.toString();
            rxBuffer.setLength(0);
            handleFrame(webSocket, msg);
        }
        webSocket.request(1);
        return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
        logEvent("DESLIGADO", "code=" + statusCode + " reason=" + reason);
        this.webSocket = null;
        scheduleReconnect();
        return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        logEvent("ERRO", error.getMessage());
        this.webSocket = null;
        scheduleReconnect();
    }

    private void handleFrame(WebSocket ws, String frame) {
        try {
            String[] p = Wire.decode(frame);
            if ("DESAFIO".equals(p[0]) && p.length >= 2) {
                String nonceB64 = p[1];
                byte[] payload = ("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);

                Signature sig = Signature.getInstance("Ed25519");
                sig.initSign(keyPair.getPrivate());
                sig.update(payload);
                String sigB64 = Wire.b64(sig.sign());

                ws.sendText(Wire.encodeProva(id, sigB64), true);
                ws.sendText(Wire.encodeSub(Wire.topicReplica(id)), true);
                ws.sendText(Wire.encodeSub(Wire.TOPICO_CTL), true);

                this.backoffMs = Wire.BACKOFF_MIN_MS;
                logEvent("LIGADO", "");
                sendInventario("init-" + System.currentTimeMillis());
                sendHeartbeat();
            } else if ("PUB".equals(p[0]) && p.length >= 3) {
                int idx = frame.indexOf(';', 4);
                String payload = frame.substring(idx + 1);
                handleProtocolMessage(payload);
            }
        } catch (Exception e) {
            logEvent("ERRO", "Erro ao processar trama: " + e.getMessage());
        }
    }

    private void handleProtocolMessage(String msg) throws Exception {
        String[] p = Wire.decode(msg);
        switch (p[0]) {
            case "STORE" -> {
                if (p.length >= 6) {
                    handleStore(p[1], Integer.parseInt(p[2]), p[3], p[4], p[5]);
                }
            }
            case "FETCH" -> {
                if (p.length >= 3) handleFetch(p[1], p[2]);
            }
            case "DELETE" -> {
                if (p.length >= 2) handleDelete(p[1]);
            }
            case "MANIFESTO" -> {
                if (p.length >= 7) handleManifestoStore(Long.parseLong(p[1]), p[2], Integer.parseInt(p[3]), p[4], p[5], p[6]);
            }
            case "MANIFESTO?" -> {
                if (p.length >= 2) handleManifestoQuery();
            }
            case "INVENTARIO?" -> {
                if (p.length >= 2) sendInventario(p[1]);
            }
            case "POSSE?" -> {
                if (p.length >= 6) {
                    handlePosse(p[1], p[2], Integer.parseInt(p[3]), Integer.parseInt(p[4]), p[5]);
                }
            }
        }
    }

    private synchronized void handleStore(String chunkId, int keyVer, String saltB64, String nonceB64, String binB64) throws Exception {
        byte[] binBytes = Wire.unb64(binB64);

        Path binPath = dataDir.resolve(chunkId + ".bin");
        Path hdrPath = dataDir.resolve(chunkId + ".hdr");

        if (Files.exists(binPath)) {
            String existingSha = Wire.sha256Hex(Files.readAllBytes(binPath));
            publishToLeader(Wire.encodeAck(id, chunkId, existingSha));
            return;
        }

        if (usedBytes.get() + binBytes.length > quotaBytes) {
            logEvent("QUOTA", "chunk=" + chunkId + " tamanho=" + binBytes.length);
            publishToLeader(Wire.encodeQuota(id, chunkId, usedBytes.get(), quotaBytes));
            return;
        }

        String sha = Wire.sha256Hex(binBytes);
        if (!sha.equalsIgnoreCase(chunkId)) {
            logEvent("ERRO", "Hash inválido no STORE para " + chunkId);
            publishToLeader(Wire.encodeErro(id, "hash-invalido:" + chunkId));
            return;
        }

        if (Wire.FALHA_3) {
            logEvent("FALHA3", "ACK antes de gravar " + chunkId);
            publishToLeader(Wire.encodeAck(id, chunkId, sha));
            try { Thread.sleep(100); } catch (InterruptedException ignored) {}
            System.exit(1);
        }

        Path tmpBin = dataDir.resolve(chunkId + ".bin.tmp");
        Files.write(tmpBin, binBytes);
        Files.move(tmpBin, binPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);

        Path tmpHdr = dataDir.resolve(chunkId + ".hdr.tmp");
        Files.writeString(tmpHdr, keyVer + ";" + saltB64 + ";" + nonceB64, StandardCharsets.UTF_8);
        Files.move(tmpHdr, hdrPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);

        recalculateUsedBytes();
        publishToLeader(Wire.encodeAck(id, chunkId, sha));
        logEvent("STORE", "chunk=" + chunkId + " bytes=" + binBytes.length);
    }

    private void handleFetch(String pedido, String chunkId) throws Exception {
        Path binPath = dataDir.resolve(chunkId + ".bin");
        Path hdrPath = dataDir.resolve(chunkId + ".hdr");
        if (!Files.exists(binPath) || !Files.exists(hdrPath)) {
            return;
        }
        byte[] binBytes = Files.readAllBytes(binPath);
        String[] hdr = Files.readString(hdrPath, StandardCharsets.UTF_8).trim().split(";", -1);
        int keyVer = hdr.length > 0 ? Integer.parseInt(hdr[0]) : 1;
        String saltB64 = hdr.length > 1 ? hdr[1] : "";
        String nonceB64 = hdr.length > 2 ? hdr[2] : "";

        publishToLeader(Wire.encodeData(id, pedido, chunkId, keyVer, saltB64, nonceB64, Wire.b64(binBytes)));
    }

    private synchronized void handleDelete(String chunkId) throws Exception {
        boolean deleted = Files.deleteIfExists(dataDir.resolve(chunkId + ".bin"));
        Files.deleteIfExists(dataDir.resolve(chunkId + ".hdr"));
        recalculateUsedBytes();
        if (deleted) {
            logEvent("REMOVIDO", chunkId);
        }
    }

    private synchronized void handleManifestoStore(long versao, String chunkId, int keyVer,
                                                   String saltB64, String nonceB64, String dadosB64) throws Exception {
        if (versao <= versaoManifesto.get()) {
            return;
        }
        String raw = Wire.encodeManifesto(versao, chunkId, keyVer, saltB64, nonceB64, dadosB64);
        Path tmp = dataDir.resolve("manifesto.bin.tmp");
        Files.writeString(tmp, raw, StandardCharsets.UTF_8);
        Files.move(tmp, manifestoFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        versaoManifesto.set(versao);
        logEvent("MANIFESTO", "v" + versao);
    }

    private synchronized void handleManifestoQuery() throws Exception {
        if (!Files.exists(manifestoFile)) return;
        String raw = Files.readString(manifestoFile, StandardCharsets.UTF_8).trim();
        if (!raw.isEmpty()) {
            publishToLeader(raw);
        }
    }

    private void handlePosse(String pedido, String chunkId, int inicio, int comprimento, String nonceB64) throws Exception {
        Path binPath = dataDir.resolve(chunkId + ".bin");
        if (!Files.exists(binPath)) return;
        byte[] all = Files.readAllBytes(binPath);
        if (inicio < 0 || comprimento <= 0 || inicio + comprimento > all.length) return;

        byte[] slice = Arrays.copyOfRange(all, inicio, inicio + comprimento);
        String digest = Wire.sha256ConcatHex(Wire.unb64(nonceB64), slice);
        publishToLeader(Wire.encodePosse(id, pedido, digest));
        logEvent("POSSE", chunkId + " [" + inicio + ".." + (inicio + comprimento) + "]");
    }

    private void sendHeartbeat() {
        WebSocket ws = this.webSocket;
        if (ws != null) {
            publishToLeader(Wire.encodeHb(id, usedBytes.get(), quotaBytes, versaoManifesto.get()));
        }
    }

    private void sendInventario(String pedido) {
        try {
            List<String> cids = listChunkIds();
            publishToLeader(Wire.encodeInventario(id, pedido, cids));
            logEvent("INVENTARIO", "n=" + cids.size());
        } catch (Exception ignored) {}
    }

    private List<String> listChunkIds() throws IOException {
        List<String> out = new ArrayList<>();
        try (var stream = Files.list(dataDir)) {
            for (Path p : stream.toList()) {
                String name = p.getFileName().toString();
                if (name.endsWith(".bin") && !name.equals("manifesto.bin") && !name.endsWith(".tmp")) {
                    out.add(name.substring(0, name.length() - 4));
                }
            }
        }
        Collections.sort(out);
        return out;
    }

    private void publishToLeader(String msg) {
        WebSocket ws = this.webSocket;
        if (ws != null) {
            ws.sendText(Wire.encodePub(Wire.TOPICO_LIDER, msg), true);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            System.exit(1);
        }
        String id = args[0];
        long quota = Long.parseLong(args[2]);
        ReplicaService svc = new ReplicaService(id, args[1], quota, args.length >= 4 ? args[3] : null);
        svc.start();
        System.out.println("ReplicaService '" + id + "' iniciado (quota=" + quota + " bytes).");
        Thread.currentThread().join();
    }
}