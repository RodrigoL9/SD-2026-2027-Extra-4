package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

public final class ArquivoCheck {

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: java -cp target/classes tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            System.exit(1);
        }

        Path pastaLider = Paths.get(args[0]);
        List<Path> pastasReplicas = new ArrayList<>();
        Path ficheiroFalhas = null;

        for (int i = 1; i < args.length; i++) {
            Path p = Paths.get(args[i]);
            if (i == args.length - 1 && Files.isRegularFile(p)) ficheiroFalhas = p;
            else pastasReplicas.add(p);
        }

        System.out.println("============================================================");
        System.out.println("RELATORIO ARQUIVOCHECK - E2-04");
        System.out.println("============================================================");

        List<Catalog.EntradaCatalogo> catalogo = new ArrayList<>();
        Path catPath = pastaLider.resolve("catalogo.txt");
        if (Files.exists(catPath)) {
            for (String line : Files.readAllLines(catPath, StandardCharsets.UTF_8)) {
                if (!line.isBlank()) {
                    Catalog.EntradaCatalogo e = Catalog.EntradaCatalogo.fromLine(line);
                    if (e != null) catalogo.add(e);
                }
            }
        }

        Map<String, Long> quotas = new LinkedHashMap<>();
        Path repPath = pastaLider.resolve("replicas.txt");
        if (Files.exists(repPath)) {
            for (String line : Files.readAllLines(repPath, StandardCharsets.UTF_8)) {
                if (line.isBlank()) continue;
                String[] p = line.split(";", -1);
                if (p.length >= 3) quotas.put(p[0], Long.parseLong(p[2]));
            }
        }

        List<String> eventosLider = Files.exists(pastaLider.resolve("eventos-lider.txt"))
                ? Files.readAllLines(pastaLider.resolve("eventos-lider.txt"), StandardCharsets.UTF_8) : Collections.emptyList();
        List<String> registosLog = Files.exists(pastaLider.resolve("registos.log"))
                ? Files.readAllLines(pastaLider.resolve("registos.log"), StandardCharsets.UTF_8) : Collections.emptyList();

        // 1. Durabilidade
        System.out.println("\n1. DURABILIDADE");
        TreeSet<Long> lsnPresentes = new TreeSet<>();
        for (String line : registosLog) {
            Chunk.LogEntry le = Chunk.LogEntry.fromLogLine(line);
            if (le != null) lsnPresentes.add(le.lsn);
        }
        Set<Long> lsnSeladosSemDuravel = new TreeSet<>();
        for (Catalog.EntradaCatalogo e : catalogo) {
            if ("SELADO".equals(e.estado)) {
                for (long l = e.lsnDe; l <= e.lsnAte; l++) lsnSeladosSemDuravel.add(l);
            }
        }

        Path refPath = pastaLider.resolve("registos-ref.log");
        if (Files.exists(refPath)) {
            List<Long> nuncaSelados = new ArrayList<>(), seladosSemDur = new ArrayList<>();
            for (String line : Files.readAllLines(refPath, StandardCharsets.UTF_8)) {
                Chunk.LogEntry le = Chunk.LogEntry.fromLogLine(line);
                if (le != null && !lsnPresentes.contains(le.lsn)) {
                    if (lsnSeladosSemDuravel.contains(le.lsn)) seladosSemDur.add(le.lsn);
                    else nuncaSelados.add(le.lsn);
                }
            }
            System.out.println("  Total LSN no registos.log final: " + lsnPresentes.size());
            System.out.println("  Em falta (nunca selados): " + nuncaSelados.size() + " -> " + nuncaSelados);
            System.out.println("  Em falta (selados sem DURAVEL): " + seladosSemDur.size() + " -> " + seladosSemDur);
        } else {
            long min = lsnPresentes.isEmpty() ? 0 : lsnPresentes.first();
            long max = lsnPresentes.isEmpty() ? 0 : lsnPresentes.last();
            List<Long> buracos = new ArrayList<>();
            for (long l = min; l <= max; l++) if (!lsnPresentes.contains(l)) buracos.add(l);
            System.out.println("  LSN presentes: " + lsnPresentes.size() + " [" + min + ".." + max + "]");
            System.out.println("  Buracos internos: " + buracos + " | Em estado SELADO (sem DURAVEL): " + lsnSeladosSemDuravel);
        }

        // Mapear disco das réplicas
        Map<String, Set<String>> chunksReais = new LinkedHashMap<>();
        Map<String, Long> bytesReais = new LinkedHashMap<>();
        for (Path pr : pastasReplicas) {
            String dn = pr.getFileName().toString();
            String repId = dn.startsWith("dados-") ? dn.substring(6) : dn;
            Set<String> cids = new TreeSet<>();
            long bytes = 0L;
            if (Files.isDirectory(pr)) {
                try (DirectoryStream<Path> ds = Files.newDirectoryStream(pr, "*.bin")) {
                    for (Path f : ds) {
                        String fn = f.getFileName().toString();
                        if (!fn.equals("manifesto.bin") && !fn.endsWith(".tmp")) {
                            cids.add(fn.substring(0, fn.length() - 4));
                            bytes += Files.size(f);
                        }
                    }
                }
            }
            chunksReais.put(repId, cids);
            bytesReais.put(repId, bytes);
        }

        // 2. Replicação final
        System.out.println("\n2. REPLICACAO FINAL (R=" + Wire.R + ")");
        int menosR = 0, igualR = 0, maisR = 0;
        for (Catalog.EntradaCatalogo e : catalogo) {
            List<String> reais = new ArrayList<>();
            for (var entry : chunksReais.entrySet()) if (entry.getValue().contains(e.chunkId)) reais.add(entry.getKey());
            if (reais.size() < Wire.R) menosR++;
            else if (reais.size() == Wire.R) igualR++;
            else maisR++;
            System.out.println("  Chunk " + e.chunkId.substring(0, 12) + "... | catalogo=" + e.replicas + " | disco=" + reais);
        }
        System.out.println("  Resumo: <R=" + menosR + " | =R=" + igualR + " | >R=" + maisR);

        // 3. Ocupação
        System.out.println("\n3. OCUPACAO");
        List<Double> pcts = new ArrayList<>();
        for (var entry : bytesReais.entrySet()) {
            String repId = entry.getKey();
            long usados = entry.getValue();
            long quota = quotas.getOrDefault(repId, 0L);
            double pct = quota > 0 ? (100.0 * usados / quota) : 0.0;
            pcts.add(pct);
            String aviso = (quota > 0 && usados > quota) ? " [EXCESSO QUOTA!]" : "";
            System.out.printf("  Replica %s: %d / %d bytes (%.2f%%)%s%n", repId, usados, quota, pct, aviso);
        }
        double media = pcts.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
        double var = pcts.stream().mapToDouble(p -> Math.pow(p - media, 2)).average().orElse(0.0);
        System.out.printf("  Desvio-padrao das percentagens: %.4f%%%n", Math.sqrt(var));

        // 4. Reparações
        System.out.println("\n4. REPARACOES");
        if (ficheiroFalhas != null && Files.exists(ficheiroFalhas)) {
            for (String fl : Files.readAllLines(ficheiroFalhas, StandardCharsets.UTF_8)) {
                if (fl.isBlank()) continue;
                String[] fp = fl.split(";", -1);
                String rep = fp[0], inst = fp.length > 1 ? fp[1] : "?";
                String tMorta = "-", tPrimRep = "-", tUltAck = "-";
                int nRep = 0;
                for (String ev : eventosLider) {
                    String[] ep = ev.split(";", 3);
                    String ts = ep[0];
                    if ("MORTA".equals(ep.length > 1 ? ep[1] : "") && ev.endsWith(";" + rep) && "-".equals(tMorta)) tMorta = ts;
                    if ("REPARACAO".equals(ep.length > 1 ? ep[1] : "")) { if ("-".equals(tPrimRep)) tPrimRep = ts; nRep++; }
                    if ("ACK".equals(ep.length > 1 ? ep[1] : "") && !"-".equals(tPrimRep)) tUltAck = ts;
                }
                System.out.println("  Falha " + rep + " (t=" + inst + "): MORTA=" + tMorta +
                        " | 1a REPARACAO=" + tPrimRep + " | Ultimo ACK=" + tUltAck + " | Chunks reparados=" + nRep);
            }
        } else {
            long totalRep = eventosLider.stream().filter(ev -> ev.contains(";REPARACAO;")).count();
            System.out.println("  Total eventos REPARACAO no log: " + totalRep);
        }

        // 5. Zero-knowledge
        System.out.println("\n5. ZERO-KNOWLEDGE");
        Set<String> substringsClaro = new HashSet<>();
        for (String line : registosLog) {
            Chunk.LogEntry le = Chunk.LogEntry.fromLogLine(line);
            String claro = le != null ? le.textoClaro() : line;
            if (claro.length() > 8) {
                substringsClaro.add(claro);
                for (int i = 0; i <= claro.length() - 9; i++) substringsClaro.add(claro.substring(i, i + 9));
            }
        }
        int fugas = 0;
        for (Path pr : pastasReplicas) {
            if (!Files.isDirectory(pr)) continue;
            try (DirectoryStream<Path> ds = Files.newDirectoryStream(pr)) {
                for (Path f : ds) {
                    if (!Files.isRegularFile(f)) continue;
                    String content = new String(Files.readAllBytes(f), StandardCharsets.ISO_8859_1);
                    for (String sub : substringsClaro) {
                        if (content.contains(sub)) {
                            fugas++;
                            System.out.println("  FUGA DETETADA em " + f + ": '" + sub + "'");
                            break;
                        }
                    }
                }
            }
        }
        System.out.println("  Ocorrencias de texto em claro (>8 chars) nas replicas: " + fugas);

        // 6. Integridade
        System.out.println("\n6. INTEGRIDADE");
        Map<String, Integer> intPorRep = new TreeMap<>(), possePorRep = new TreeMap<>();
        for (String ev : eventosLider) {
            String[] ep = ev.split(";");
            if (ep.length >= 4 && "INTEGRIDADE".equals(ep[1])) {
                intPorRep.merge(ep[3].trim(), 1, Integer::sum);
            }
            if (ep.length >= 3 && "POSSE_FALHOU".equals(ep[1])) {
                String rep = ep[2].split(" ")[0].trim();
                possePorRep.merge(rep, 1, Integer::sum);
            }
        }
        System.out.println("  Eventos INTEGRIDADE por replica: " + intPorRep);
        System.out.println("  Eventos POSSE_FALHOU por replica: " + possePorRep);
    }
}