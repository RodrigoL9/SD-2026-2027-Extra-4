package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BiConsumer;

public final class PubSubHub extends WebSocketServer {

    private final ReplicaRegistry registry;
    private final BiConsumer<String, String> messageHandler;
    private final BiConsumer<String, String> logger;

    private final ConcurrentHashMap<String, Set<WebSocket>> topics = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<WebSocket, String> authenticatedReplica = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, WebSocket> connByReplica = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<WebSocket, String> pendingNonce = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<WebSocket, String> pendingId = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> tokens = new ConcurrentHashMap<>();
    private final SecureRandom rng = new SecureRandom();

    public PubSubHub(int port, ReplicaRegistry registry,
                     BiConsumer<String, String> messageHandler,
                     BiConsumer<String, String> logger) {
        super(new InetSocketAddress(port));
        setReuseAddr(true);
        this.registry = registry;
        this.messageHandler = messageHandler;
        this.logger = logger;
    }

    public String gerarToken() {
        String chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        StringBuilder sb = new StringBuilder(24);
        for (int i = 0; i < 24; i++) sb.append(chars.charAt(rng.nextInt(chars.length())));
        String tok = sb.toString();
        tokens.put(tok, System.currentTimeMillis() + 600_000L);
        return tok;
    }

    public void disconnectReplica(String id) {
        WebSocket ws = connByReplica.remove(id);
        if (ws != null) {
            authenticatedReplica.remove(ws);
            try { ws.close(4000, "Removida pelo administrador"); } catch (Exception ignored) {}
        }
    }

    public void publish(String topic, String payload) {
        Set<WebSocket> subs = topics.get(topic);
        if (subs == null || subs.isEmpty()) return;
        String frame = Wire.encodePub(topic, payload);
        for (WebSocket ws : subs) {
            if (ws.isOpen()) {
                try { ws.send(frame); } catch (Exception ignored) {}
            }
        }
    }

    @Override public void onOpen(WebSocket conn, ClientHandshake handshake) {}

    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        String rep = authenticatedReplica.remove(conn);
        if (rep != null) connByReplica.remove(rep, conn);
        pendingNonce.remove(conn);
        pendingId.remove(conn);
        for (Set<WebSocket> subs : topics.values()) subs.remove(conn);
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        logger.accept("ERRO", "WebSocket: " + ex.getMessage());
    }

    @Override
    public void onStart() {
        System.out.println("[PubSubHub] À escuta no porto " + getPort());
    }

    @Override
    public void onMessage(WebSocket conn, String raw) {
        if (raw == null) return;
        if (raw.startsWith("SUB;")) {
            String topic = raw.substring(4).trim();
            topics.computeIfAbsent(topic, k -> ConcurrentHashMap.newKeySet()).add(conn);
            return;
        }
        String[] p = Wire.decode(raw);
        if ("OLA".equals(p[0])) {
            handleOla(conn, p);
            return;
        }
        if ("PROVA".equals(p[0])) {
            handleProva(conn, p);
            return;
        }
        if (!"PUB".equals(p[0]) || p.length < 3) return;

        int idx = raw.indexOf(';', 4);
        String topic = raw.substring(4, idx);
        String payload = raw.substring(idx + 1);

        if (!Wire.TOPICO_LIDER.equals(topic)) return;

        String authId = authenticatedReplica.get(conn);
        if (authId == null) return;

        String[] mp = Wire.decode(payload);
        if (!"MANIFESTO".equals(mp[0])) {
            if (mp.length < 2 || !authId.equals(mp[1])) {
                logger.accept("SPOOF", "aut=" + authId + " msg=" + mp[0] + " rem=" + (mp.length > 1 ? mp[1] : ""));
                return;
            }
        }
        messageHandler.accept(authId, payload);
    }

    private void handleOla(WebSocket conn, String[] p) {
        if (p.length < 2 || p[1].isBlank()) return;
        String id = p[1].trim();

        if (p.length >= 4 && !p[2].isBlank() && !p[3].isBlank()) {
            String pubB64 = p[2].trim();
            String token = p[3].trim();
            Long exp = tokens.remove(token);
            if (exp == null || System.currentTimeMillis() > exp) {
                logger.accept("AUTH_FALHOU", id + " token-invalido");
                try { conn.close(4001, "Token invalido ou expirado"); } catch (Exception ignored) {}
                return;
            }
            try {
                KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(Wire.unb64(pubB64)));
                registry.registarReplica(id, pubB64);
            } catch (Exception e) {
                try { conn.close(4002, "Chave publica invalida"); } catch (Exception ignored) {}
                return;
            }
        } else if (!registry.existe(id)) {
            logger.accept("AUTH_FALHOU", id + " desconhecida");
            try { conn.close(4003, "Replica nao registada"); } catch (Exception ignored) {}
            return;
        }

        byte[] nonce = new byte[32];
        rng.nextBytes(nonce);
        String nonceB64 = Wire.b64(nonce);
        pendingId.put(conn, id);
        pendingNonce.put(conn, nonceB64);
        conn.send(Wire.encodeDesafio(nonceB64));
    }

    private void handleProva(WebSocket conn, String[] p) {
        if (p.length < 3) return;
        String id = p[1].trim();
        String sigB64 = p[2].trim();
        String expId = pendingId.remove(conn);
        String nonceB64 = pendingNonce.remove(conn);

        if (expId == null || nonceB64 == null || !expId.equals(id)) {
            try { conn.close(4004, "Desafio invalido"); } catch (Exception ignored) {}
            return;
        }
        String pubB64 = registry.getChavePublica(id);
        if (pubB64 == null) {
            try { conn.close(4005, "Chave ausente"); } catch (Exception ignored) {}
            return;
        }
        try {
            PublicKey pub = KeyFactory.getInstance("Ed25519")
                    .generatePublic(new X509EncodedKeySpec(Wire.unb64(pubB64)));
            Signature sig = Signature.getInstance("Ed25519");
            sig.initVerify(pub);
            sig.update(("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
            if (sig.verify(Wire.unb64(sigB64))) {
                authenticatedReplica.put(conn, id);
                connByReplica.put(id, conn);
                registry.onAutenticada(id, logger);
                logger.accept("AUTH_OK", id);
            } else {
                logger.accept("AUTH_FALHOU", id + " assinatura-invalida");
                conn.close(4006, "Assinatura invalida");
            }
        } catch (Exception e) {
            try { conn.close(4007, "Erro verificacao"); } catch (Exception ignored) {}
        }
    }
}