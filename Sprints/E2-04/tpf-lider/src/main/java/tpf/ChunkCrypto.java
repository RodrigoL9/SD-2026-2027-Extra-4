package tpf;

import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;

public final class ChunkCrypto {

    public static final class Sealed {
        public final String id;
        public final int keyVersion;
        public final byte[] salt;
        public final byte[] nonce;
        public final byte[] ciphertext;

        public Sealed(String id, int keyVersion, byte[] salt, byte[] nonce, byte[] ciphertext) {
            this.id = id;
            this.keyVersion = keyVersion;
            this.salt = salt;
            this.nonce = nonce;
            this.ciphertext = ciphertext;
        }
    }

    private final byte[] masterKey;
    private final int currentKeyVersion;
    private final SecureRandom rng = new SecureRandom();

    public ChunkCrypto(byte[] masterKey, int currentKeyVersion) {
        this.masterKey = Arrays.copyOf(masterKey, masterKey.length);
        this.currentKeyVersion = currentKeyVersion;
    }

    public int getCurrentKeyVersion() {
        return currentKeyVersion;
    }

    public static byte[] aadChunk(int keyVersion, long lsnDe, long lsnAte) {
        return ("tpf-chunk|v" + keyVersion + "|" + lsnDe + "|" + lsnAte).getBytes(StandardCharsets.UTF_8);
    }

    public static byte[] aadManifesto(int keyVersion, long versaoManifesto) {
        return ("tpf-manifesto|v" + keyVersion + "|" + versaoManifesto).getBytes(StandardCharsets.UTF_8);
    }

    private byte[] deriveKey(byte[] salt, int keyVersion) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(salt, "HmacSHA256"));
        byte[] prk = mac.doFinal(masterKey);

        mac.init(new SecretKeySpec(prk, "HmacSHA256"));
        mac.update(("tpf-hkdf-v" + keyVersion).getBytes(StandardCharsets.UTF_8));
        mac.update((byte) 0x01);
        return Arrays.copyOf(mac.doFinal(), 32);
    }

    public Sealed seal(byte[] plaintext) throws Exception {
        return seal(plaintext, null);
    }

    public Sealed seal(byte[] plaintext, byte[] aad) throws Exception {
        byte[] salt = new byte[16];
        rng.nextBytes(salt);

        byte[] nonce = new byte[12];
        if (!Wire.FALHA_6) {
            rng.nextBytes(nonce);
        }

        byte[] key = deriveKey(salt, currentKeyVersion);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, nonce));
        if (aad != null) cipher.updateAAD(aad);
        byte[] ct = cipher.doFinal(plaintext);

        // Falha 2: chunkId calculado sobre o texto em claro em vez do texto cifrado
        String id = Wire.FALHA_2 ? Wire.sha256Hex(plaintext) : Wire.sha256Hex(ct);
        return new Sealed(id, currentKeyVersion, salt, nonce, ct);
    }

    public byte[] open(String expectedChunkId, int keyVersion, byte[] salt, byte[] nonce, byte[] ciphertext, byte[] aad) throws Exception {
        // Verificar hash SHA-256 ANTES de decifrar
        String actualHash = Wire.sha256Hex(ciphertext);
        if (expectedChunkId != null && !expectedChunkId.equalsIgnoreCase(actualHash)) {
            throw new SecurityException("Hash SHA-256 inválido antes de decifrar");
        }

        byte[] key = deriveKey(salt, keyVersion);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, nonce));
        if (aad != null) cipher.updateAAD(aad);
        return cipher.doFinal(ciphertext);
    }
}