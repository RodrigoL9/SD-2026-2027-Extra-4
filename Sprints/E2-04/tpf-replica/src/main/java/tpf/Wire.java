package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

public final class Wire {

    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";

    public static String topicReplica(String id) {
        return "tpf-r-" + id;
    }

    // Parâmetros E2-03 (-Dtpf.*)
    public static volatile int R = intProp("tpf.r", 3);
    public static final int W_MIN = intProp("tpf.w", 2);
    public static final double ALFA = doubleProp("tpf.alfa", 1.0);
    public static final long PERIODO_HB_MS = longProp("tpf.periodoHb", 2000L);
    public static final long SUSPEITA_MS = longProp("tpf.suspeita", 5000L);
    public static final long MORTA_MS = longProp("tpf.morta", 10000L);
    public static final long ACK_TIMEOUT_MS = longProp("tpf.ackTimeout", 4000L);
    public static final long SELAGEM_MS = longProp("tpf.selagem", 5000L);
    public static final int CHUNK_MAX_BYTES = intProp("tpf.chunkMaxBytes", 4096);
    public static final int PAD_BYTES = intProp("tpf.padBytes", 4096);
    public static final long MARGEM_BYTES = longProp("tpf.margemBytes", 65536L);
    public static final int PORTO = intProp("tpf.porto", 8765);
    public static final long BACKOFF_MIN_MS = 1000L;
    public static final long BACKOFF_MAX_MS = 16000L;
    public static final int MAX_RONDAS = 3;

    // Parâmetros E2-04 (-Dtpf.*)
    public static final long RECONCILIACAO_MS = longProp("tpf.reconciliacao", 5000L);
    public static final long MANIFESTO_MS = longProp("tpf.manifesto", 15000L);
    public static final long ESPERA_MANIFESTO_MS = longProp("tpf.esperaManifesto", 10000L);
    public static final int REPARACOES_POR_RONDA = intProp("tpf.reparacoes", 20);
    public static final int DESAFIOS_POR_CHUNK = 8;
    public static final int DESAFIO_BYTES = 1024;

    // Falhas injetadas (Secção 12)
    public static final boolean FALHA_1 = boolProp("tpf.falha1", "falha1"); // reserva desativada
    public static final boolean FALHA_2 = boolProp("tpf.falha2", "falha2"); // chunkId sobre texto em claro
    public static final boolean FALHA_3 = boolProp("tpf.falha3", "falha3"); // ACK antes de gravar + exit
    public static final boolean FALHA_4 = boolProp("tpf.falha4", "falha4"); // reconciliador conta só VIVA
    public static final boolean FALHA_5 = boolProp("tpf.falha5", "falha5"); // recuperarTudo aceita 1º manifesto
    public static final boolean FALHA_6 = boolProp("tpf.falha6", "falha6"); // nonce fixo a zero

    public static int quorumDuravel(int r) {
        return Math.min(Math.max(1, r), W_MIN);
    }

    private static int intProp(String key, int def) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) return def;
        try { return Integer.parseInt(v.trim()); } catch (NumberFormatException e) { return def; }
    }

    private static long longProp(String key, long def) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) return def;
        try { return Long.parseLong(v.trim()); } catch (NumberFormatException e) { return def; }
    }

    private static double doubleProp(String key, double def) {
        String v = System.getProperty(key);
        if (v == null || v.isBlank()) return def;
        try { return Double.parseDouble(v.trim()); } catch (NumberFormatException e) { return def; }
    }

    private static boolean boolProp(String k1, String k2) {
        return Boolean.parseBoolean(System.getProperty(k1, System.getProperty(k2, "false")));
    }

    // Framing Pub/Sub
    public static String encodeSub(String topico) { return "SUB;" + topico; }
    public static String encodePub(String topico, String payload) { return "PUB;" + topico + ";" + payload; }

    // Mensagens E2-03
    public static String encodeOlaPrimeiro(String id, String pubB64, String token) {
        return "OLA;" + id + ";" + pubB64 + ";" + token;
    }
    public static String encodeOla(String id) { return "OLA;" + id; }
    public static String encodeDesafio(String nonceB64) { return "DESAFIO;" + nonceB64; }
    public static String encodeProva(String id, String sigB64) { return "PROVA;" + id + ";" + sigB64; }
    public static String encodeHb(String id, long usados, long quota, long versaoManifesto) {
        return "HB;" + id + ";" + usados + ";" + quota + ";" + versaoManifesto;
    }
    public static String encodeStore(String chunkId, int versaoChave, String saltB64, String nonceB64, String dadosB64) {
        return "STORE;" + chunkId + ";" + versaoChave + ";" + saltB64 + ";" + nonceB64 + ";" + dadosB64;
    }
    public static String encodeAck(String replica, String chunkId, String sha256) {
        return "ACK;" + replica + ";" + chunkId + ";" + sha256;
    }
    public static String encodeQuota(String replica, String chunkId, long usados, long quota) {
        return "QUOTA;" + replica + ";" + chunkId + ";" + usados + ";" + quota;
    }
    public static String encodeErro(String replica, String motivo) {
        return "ERRO;" + replica + ";" + motivo.replace(';', '_');
    }

    // Mensagens E2-04
    public static String encodeFetch(String pedido, String chunkId) {
        return "FETCH;" + pedido + ";" + chunkId;
    }
    public static String encodeData(String replica, String pedido, String chunkId, int versaoChave,
                                    String saltB64, String nonceB64, String dadosB64) {
        return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";" + saltB64 + ";" + nonceB64 + ";" + dadosB64;
    }
    public static String encodeDelete(String chunkId) {
        return "DELETE;" + chunkId;
    }
    public static String encodeManifesto(long versao, String chunkId, int versaoChave,
                                         String saltB64, String nonceB64, String dadosB64) {
        return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";" + saltB64 + ";" + nonceB64 + ";" + dadosB64;
    }
    public static String encodeManifestoPedido(String pedido) {
        return "MANIFESTO?;" + pedido;
    }
    public static String encodeInventarioPedido(String pedido) {
        return "INVENTARIO?;" + pedido;
    }
    public static String encodeInventario(String replica, String pedido, List<String> chunkIds) {
        String lista = (chunkIds == null || chunkIds.isEmpty()) ? "" : String.join(",", chunkIds);
        int n = (chunkIds == null) ? 0 : chunkIds.size();
        return "INVENTARIO;" + replica + ";" + pedido + ";" + n + ";" + lista;
    }
    public static String encodePossePedido(String pedido, String chunkId, int inicio, int comprimento, String nonceB64) {
        return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + nonceB64;
    }
    public static String encodePosse(String replica, String pedido, String sha256) {
        return "POSSE;" + replica + ";" + pedido + ";" + sha256;
    }

    public static String[] decode(String raw) {
        if (raw == null || raw.isEmpty()) return new String[]{""};
        return raw.split(";", -1);
    }

    public static String b64(byte[] data) { return Base64.getEncoder().encodeToString(data); }
    public static byte[] unb64(String s) { return Base64.getDecoder().decode(s); }

    public static String sha256Hex(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (Exception e) { throw new RuntimeException(e); }
    }

    public static String sha256ConcatHex(byte[] a, byte[] b) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(a);
            md.update(b);
            return HexFormat.of().formatHex(md.digest());
        } catch (Exception e) { throw new RuntimeException(e); }
    }

    public static byte[] utf8(String s) { return s.getBytes(StandardCharsets.UTF_8); }
}