package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

public final class Catalog {

    public static final class EntradaCatalogo {
        public final String chunkId;
        public final long lsnDe;
        public final long lsnAte;
        public final long tamanho;
        public final int versaoChave;
        public final String saltB64;
        public final String nonceB64;
        public final Set<String> replicas = new LinkedHashSet<>();
        public String estado;

        public EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho,
                               int versaoChave, String saltB64, String nonceB64,
                               Collection<String> reps, String estado) {
            this.chunkId = chunkId;
            this.lsnDe = lsnDe;
            this.lsnAte = lsnAte;
            this.tamanho = tamanho;
            this.versaoChave = versaoChave;
            this.saltB64 = saltB64;
            this.nonceB64 = nonceB64;
            if (reps != null) this.replicas.addAll(reps);
            this.estado = estado;
        }

        public String toLine() {
            return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";"
                    + versaoChave + ";" + saltB64 + ";" + nonceB64 + ";" + estado + ";" + String.join(",", replicas);
        }

        public static EntradaCatalogo fromLine(String line) {
            String[] p = line.split(";", -1);
            if (p.length < 9) return null;
            List<String> reps = new ArrayList<>();
            if (!p[8].isBlank()) {
                for (String r : p[8].split(",")) if (!r.isBlank()) reps.add(r.trim());
            }
            return new EntradaCatalogo(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]), Long.parseLong(p[3]),
                    Integer.parseInt(p[4]), p[5], p[6], reps, p[7]);
        }

        public EntradaCatalogo copia() {
            return new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, versaoChave, saltB64, nonceB64, replicas, estado);
        }
    }

    private final Path catFile;
    private final Path verFile;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();
    private long versaoManifesto = 0L;
    private boolean dirty = false;

    public Catalog(Path baseDir) throws IOException {
        this.catFile = baseDir.resolve("catalogo.txt");
        this.verFile = baseDir.resolve("manifesto_ver.txt");
        load();
    }

    private synchronized void load() throws IOException {
        if (Files.exists(verFile)) {
            String v = Files.readString(verFile, StandardCharsets.UTF_8).trim();
            if (!v.isEmpty()) versaoManifesto = Long.parseLong(v);
        }
        if (Files.exists(catFile)) {
            for (String line : Files.readAllLines(catFile, StandardCharsets.UTF_8)) {
                if (line.isBlank()) continue;
                EntradaCatalogo e = EntradaCatalogo.fromLine(line);
                if (e != null) entradas.put(e.chunkId, e);
            }
        }
    }

    public synchronized void saveAtomic() throws IOException {
        List<String> lines = new ArrayList<>(entradas.size());
        for (EntradaCatalogo e : entradas.values()) lines.add(e.toLine());
        Path tmp = catFile.resolveSibling("catalogo.txt.tmp");
        Files.write(tmp, lines, StandardCharsets.UTF_8);
        Files.move(tmp, catFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private synchronized void saveVersionAtomic() throws IOException {
        Path tmp = verFile.resolveSibling("manifesto_ver.txt.tmp");
        Files.writeString(tmp, Long.toString(versaoManifesto), StandardCharsets.UTF_8);
        Files.move(tmp, verFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    public synchronized long getVersaoManifesto() { return versaoManifesto; }

    public synchronized long proximaVersaoManifesto() throws IOException {
        versaoManifesto++;
        saveVersionAtomic();
        return versaoManifesto;
    }

    public synchronized void definirVersaoMinima(long minVer) throws IOException {
        if (minVer > versaoManifesto) {
            versaoManifesto = minVer;
            saveVersionAtomic();
        }
    }

    public synchronized boolean consumirAlterado() {
        boolean prev = dirty;
        dirty = false;
        return prev;
    }

    public synchronized void adicionar(String chunkId, long lsnDe, long lsnAte, long tamanho,
                                       int versaoChave, String saltB64, String nonceB64) throws IOException {
        entradas.put(chunkId, new EntradaCatalogo(
                chunkId, lsnDe, lsnAte, tamanho, versaoChave, saltB64, nonceB64, List.of(), "SELADO"));
        dirty = true;
        saveAtomic();
    }

    public synchronized boolean confirmar(String chunkId, String replicaId, int quorum) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return false;
        boolean added = e.replicas.add(replicaId);
        boolean becameDurable = false;
        if ("SELADO".equals(e.estado) && e.replicas.size() >= quorum) {
            e.estado = "DURAVEL";
            becameDurable = true;
        }
        if (added || becameDurable) {
            dirty = true;
            saveAtomic();
        }
        return becameDurable;
    }

    public synchronized boolean adicionarReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return false;
        if (e.replicas.add(replica)) {
            if ("SELADO".equals(e.estado) && e.replicas.size() >= Wire.quorumDuravel(Wire.R)) {
                e.estado = "DURAVEL";
            }
            dirty = true;
            saveAtomic();
            return true;
        }
        return false;
    }

    public synchronized boolean removerReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return false;
        if (e.replicas.remove(replica)) {
            dirty = true;
            saveAtomic();
            return true;
        }
        return false;
    }

    public synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> out = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.lsnAte >= lsnDe && e.lsnDe <= lsnAte) out.add(e.copia());
        }
        out.sort(Comparator.comparingLong(a -> a.lsnDe));
        return out;
    }

    public synchronized int copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return 0;
        int count = 0;
        for (String r : e.replicas) {
            ReplicaRegistry.ReplicaInfo info = registry.get(r);
            if (info == null) continue;
            String st = info.monitor.getState();
            if (Wire.FALHA_4) {
                if ("VIVA".equals(st)) count++;
            } else {
                if (!"MORTA".equals(st)) count++;
            }
        }
        return count;
    }

    public synchronized List<String> replicasNaoMortas(String chunkId, ReplicaRegistry registry) {
        EntradaCatalogo e = entradas.get(chunkId);
        List<String> out = new ArrayList<>();
        if (e == null) return out;
        for (String r : e.replicas) {
            ReplicaRegistry.ReplicaInfo info = registry.get(r);
            if (info != null && !"MORTA".equals(info.monitor.getState())) out.add(r);
        }
        return out;
    }

    public synchronized EntradaCatalogo get(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? null : e.copia();
    }

    public synchronized boolean contem(String chunkId) { return entradas.containsKey(chunkId); }

    public synchronized List<EntradaCatalogo> all() {
        List<EntradaCatalogo> out = new ArrayList<>(entradas.size());
        for (EntradaCatalogo e : entradas.values()) out.add(e.copia());
        return out;
    }

    public synchronized long maiorLsn() {
        long max = 0L;
        for (EntradaCatalogo e : entradas.values()) if (e.lsnAte > max) max = e.lsnAte;
        return max;
    }

    public synchronized byte[] paraManifesto() {
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) sb.append(e.toLine()).append('\n');
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    public synchronized void deManifesto(byte[] bytes) throws IOException {
        entradas.clear();
        String txt = new String(bytes, StandardCharsets.UTF_8);
        for (String line : txt.split("\n")) {
            if (line.isBlank()) continue;
            EntradaCatalogo e = EntradaCatalogo.fromLine(line.trim());
            if (e != null) entradas.put(e.chunkId, e);
        }
        saveAtomic();
    }
}