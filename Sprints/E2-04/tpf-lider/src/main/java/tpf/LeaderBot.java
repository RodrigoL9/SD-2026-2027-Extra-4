package tpf;

import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.events.session.ReadyEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionMapping;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.interactions.commands.build.SubcommandData;
import net.dv8tion.jda.api.requests.GatewayIntent;
import net.dv8tion.jda.api.utils.FileUpload;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class LeaderBot extends ListenerAdapter implements Reconciler.RepairSender {

    private static final String ADMIN_ROLE = "admin-arquivo";
    private static final String ARCHIVE_CHANNEL = "arquivo";
    private static final Set<String> ADMIN_COMMANDS = Set.of(
            "config", "replica-token", "replica-remover", "rajada"
    );

    private final String guildId;
    private final boolean registerCommands;
    private final Path baseDir;
    private final Path logFile;
    private final Path sealedDir;
    private final Path eventsFile;

    private final ChunkCrypto crypto;
    private final Placement placement;
    private final ReplicaRegistry registry;
    private final Catalog catalog;
    private final PubSubHub hub;
    private final Reconciler reconciler;
    private final Recovery recovery;

    private final AtomicInteger currentR = new AtomicInteger(Wire.R);
    private final AtomicLong nextLsn = new AtomicLong(1L);

    private final Object openChunkLock = new Object();
    private final List<Chunk.LogEntry> openEntries = new ArrayList<>();
    private int openApproxBytes = 4;
    private ScheduledFuture<?> sealTimerFuture = null;

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);
    private final Map<String, Set<String>> attemptedReplicas = new ConcurrentHashMap<>();
    private final Map<String, Set<String>> pendingTargets = new ConcurrentHashMap<>();
    private final Set<String> repairTargets = ConcurrentHashMap.newKeySet();

    public LeaderBot(String guildId, boolean registerCommands, Path baseDir) throws Exception {
        this.guildId = guildId;
        this.registerCommands = registerCommands;
        this.baseDir = baseDir;
        this.logFile = baseDir.resolve("registos.log");
        this.sealedDir = baseDir.resolve("selados");
        this.eventsFile = baseDir.resolve("eventos-lider.txt");
        Files.createDirectories(sealedDir);

        Path mkPath = baseDir.resolve("master.key");
        Path catPath = baseDir.resolve("catalogo.txt");
        boolean hadMaster = Files.exists(mkPath);
        boolean hadCatalog = Files.exists(catPath);

        if (!hadMaster) {
            throw new IllegalStateException("Ficheiro master.key não encontrado em " + mkPath.toAbsolutePath());
        }

        byte[] mk = Files.readAllBytes(mkPath);
        this.crypto = new ChunkCrypto(mk, 1);
        this.placement = new Placement(Wire.ALFA, Wire.MARGEM_BYTES);
        this.registry = new ReplicaRegistry(baseDir);
        this.catalog = new Catalog(baseDir);
        this.hub = new PubSubHub(Wire.PORTO, registry, this::onReplicaMessage, this::logEvent);
        this.reconciler = new Reconciler(catalog, registry, crypto, placement, hub, baseDir, this::logEvent);
        this.recovery = new Recovery(catalog, registry, crypto, hub, logFile, this::logEvent);
        this.reconciler.setDependencias(this, recovery);

        if (hadCatalog) {
            initLsnFromLogAndCatalog();
        }

        hub.start();
        scheduler.scheduleAtFixedRate(
                () -> registry.atualizarEstados(System.currentTimeMillis(), this::logEvent),
                1000L, 1000L, TimeUnit.MILLISECONDS
        );

        if (hadMaster && !hadCatalog) {
            recovery.recuperarTudo(nextLsn);
        }

        reconciler.start();
    }

    private void initLsnFromLogAndCatalog() throws IOException {
        long max = catalog.maiorLsn();
        if (Files.exists(logFile)) {
            for (String line : Files.readAllLines(logFile, StandardCharsets.UTF_8)) {
                if (!line.isBlank()) {
                    Chunk.LogEntry le = Chunk.LogEntry.fromLogLine(line);
                    if (le != null) max = Math.max(max, le.lsn);
                }
            }
        }
        nextLsn.set(max + 1);
    }

    public static void main(String[] args) throws Exception {
        String token = loadConfig("DISCORD_TOKEN", "token.txt");
        String guildId = loadConfig("DISCORD_GUILD_ID", "guild.txt");

        if (token == null || token.isBlank()) {
            System.err.println("Erro: Token não encontrado. Define DISCORD_TOKEN ou cria token.txt.");
            System.exit(1);
        }
        if (guildId == null || guildId.isBlank()) {
            System.err.println("Erro: ID do servidor não encontrado. Define DISCORD_GUILD_ID ou cria guild.txt.");
            System.exit(1);
        }

        boolean registerCommands = Arrays.stream(args)
                .anyMatch(arg -> arg.equalsIgnoreCase("--register") || arg.equalsIgnoreCase("--register-commands"))
                || "true".equalsIgnoreCase(System.getenv("REGISTER_COMMANDS"));

        LeaderBot bot = new LeaderBot(guildId.trim(), registerCommands, Path.of("."));

        JDA jda = JDABuilder.createDefault(token.trim())
                .enableIntents(GatewayIntent.GUILD_MESSAGES, GatewayIntent.MESSAGE_CONTENT)
                .addEventListeners(bot)
                .build();

        jda.awaitReady();
    }

    private static String loadConfig(String envVar, String fallbackFile) {
        String val = System.getenv(envVar);
        if (val != null && !val.isBlank()) return val;
        try {
            Path path = Path.of(fallbackFile);
            if (Files.exists(path)) return Files.readString(path).trim();
        } catch (Exception ignored) {}
        return null;
    }

    private synchronized void logEvent(String evento, String detalhe) {
        String line = System.currentTimeMillis() + ";" + evento + ";" + detalhe + "\n";
        try {
            Files.writeString(eventsFile, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("Erro ao escrever evento: " + e.getMessage());
        }
    }

    public Chunk.LogEntry ingestRecord(String autor, String canal, String texto) throws Exception {
        long lsn = nextLsn.getAndIncrement();
        long now = System.currentTimeMillis();
        String b64 = Base64.getEncoder().encodeToString(texto.getBytes(StandardCharsets.UTF_8));
        Chunk.LogEntry entry = new Chunk.LogEntry(lsn, now, autor, canal, b64);

        byte[] lineBytes = (entry.toLogLine() + "\n").getBytes(StandardCharsets.UTF_8);
        synchronized (logFile) {
            try (FileChannel fc = FileChannel.open(logFile,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                fc.write(ByteBuffer.wrap(lineBytes));
                fc.force(true);
            }
        }
        logEvent("REGISTO", "lsn=" + lsn + " autor=" + autor + " canal=" + canal);

        boolean sealNow = false;
        synchronized (openChunkLock) {
            if (openEntries.isEmpty()) {
                sealTimerFuture = scheduler.schedule(this::sealOpenChunkSafe, Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
            }
            openEntries.add(entry);
            openApproxBytes += lineBytes.length;
            if (openApproxBytes >= Wire.CHUNK_MAX_BYTES) sealNow = true;
        }
        if (sealNow) sealOpenChunkSafe();
        return entry;
    }

    private void sealOpenChunkSafe() {
        List<Chunk.LogEntry> batch;
        synchronized (openChunkLock) {
            if (openEntries.isEmpty()) return;
            batch = new ArrayList<>(openEntries);
            openEntries.clear();
            openApproxBytes = 4;
            if (sealTimerFuture != null) {
                sealTimerFuture.cancel(false);
                sealTimerFuture = null;
            }
        }

        try {
            long lsnDe = batch.get(0).lsn;
            long lsnAte = batch.get(batch.size() - 1).lsn;
            byte[] padded = Chunk.pack(batch, Wire.PAD_BYTES);
            byte[] aad = ChunkCrypto.aadChunk(crypto.getCurrentKeyVersion(), lsnDe, lsnAte);
            ChunkCrypto.Sealed sealed = crypto.seal(padded, aad);

            String saltB64 = Wire.b64(sealed.salt);
            String nonceB64 = Wire.b64(sealed.nonce);
            String ctB64 = Wire.b64(sealed.ciphertext);

            Path tmp = sealedDir.resolve(sealed.id + ".bin.tmp");
            Path dst = sealedDir.resolve(sealed.id + ".bin");
            Files.writeString(tmp, sealed.keyVersion + ";" + saltB64 + ";" + nonceB64 + ";" + ctB64, StandardCharsets.UTF_8);
            Files.move(tmp, dst, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);

            reconciler.gerarDesafios(sealed.id, sealed.ciphertext);
            catalog.adicionar(sealed.id, lsnDe, lsnAte, sealed.ciphertext.length, sealed.keyVersion, saltB64, nonceB64);
            logEvent("SELADO", "chunk=" + sealed.id + " lsn=" + lsnDe + ".." + lsnAte + " bytes=" + sealed.ciphertext.length);

            attemptedReplicas.put(sealed.id, ConcurrentHashMap.newKeySet());
            pendingTargets.put(sealed.id, ConcurrentHashMap.newKeySet());
            enviarRonda(sealed.id, 1);
        } catch (Exception e) {
            logEvent("ERRO", "Falha ao selar chunk: " + e.getMessage());
        }
    }

    private void enviarRonda(String chunkId, int ronda) {
        try {
            Catalog.EntradaCatalogo entry = catalog.get(chunkId);
            if (entry == null) return;

            int rTarget = currentR.get();
            int confirmadas = entry.replicas.size();
            int emFalta = rTarget - confirmadas;
            if (emFalta <= 0) return;

            if (ronda > 1) logEvent("RONDA", chunkId + " " + ronda);

            Set<String> tentadas = attemptedReplicas.computeIfAbsent(chunkId, k -> ConcurrentHashMap.newKeySet());
            Set<String> exclude = new HashSet<>(tentadas);
            exclude.addAll(entry.replicas);

            List<String> chosen = registry.reserveAndChoose(chunkId, entry.tamanho, emFalta, exclude, placement);
            int previstas = confirmadas + chosen.size();
            if (previstas < rTarget) logEvent("SUBREPLICADO", chunkId + " " + previstas + "/" + rTarget);

            if (chosen.isEmpty()) {
                if (ronda < Wire.MAX_RONDAS) {
                    scheduler.schedule(() -> enviarRonda(chunkId, ronda + 1), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                }
                return;
            }

            String storeMsg = buildStoreMessage(entry);
            if (storeMsg == null) return;

            Set<String> pending = pendingTargets.computeIfAbsent(chunkId, k -> ConcurrentHashMap.newKeySet());
            tentadas.addAll(chosen);
            pending.addAll(chosen);

            for (String repId : chosen) {
                hub.publish(Wire.topicReplica(repId), storeMsg);
                logEvent("STORE", chunkId + " -> " + repId);
            }

            scheduler.schedule(() -> onAckTimeout(chunkId, entry.tamanho, chosen, ronda, false),
                    Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            logEvent("ERRO", "Erro na ronda de colocação: " + e.getMessage());
        }
    }

    @Override
    public void sendRepairStore(Catalog.EntradaCatalogo entry, String destReplicaId, byte[] ciphertext) {
        String key = entry.chunkId + "|" + destReplicaId;
        repairTargets.add(key);
        pendingTargets.computeIfAbsent(entry.chunkId, k -> ConcurrentHashMap.newKeySet()).add(destReplicaId);

        String storeMsg = Wire.encodeStore(
                entry.chunkId, entry.versaoChave, entry.saltB64, entry.nonceB64, Wire.b64(ciphertext));
        hub.publish(Wire.topicReplica(destReplicaId), storeMsg);
        logEvent("STORE", entry.chunkId + " -> " + destReplicaId + " (reparacao)");

        scheduler.schedule(() -> onAckTimeout(entry.chunkId, entry.tamanho, List.of(destReplicaId), 1, true),
                Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private void onAckTimeout(String chunkId, long size, List<String> sentTargets, int ronda, boolean isRepair) {
        Set<String> pending = pendingTargets.get(chunkId);
        for (String repId : sentTargets) {
            if (pending != null && pending.remove(repId)) {
                registry.libertar(chunkId, repId, size);
                if (repairTargets.remove(chunkId + "|" + repId)) {
                    reconciler.decReparacoes();
                }
            }
        }
        if (isRepair) return;

        Catalog.EntradaCatalogo entry = catalog.get(chunkId);
        if (entry == null) return;

        int rTarget = currentR.get();
        if (entry.replicas.size() < rTarget) {
            if (ronda < Wire.MAX_RONDAS) enviarRonda(chunkId, ronda + 1);
            else logEvent("SUBREPLICADO", chunkId + " " + entry.replicas.size() + "/" + rTarget);
        }
    }

    private String buildStoreMessage(Catalog.EntradaCatalogo entry) throws IOException {
        Path file = sealedDir.resolve(entry.chunkId + ".bin");
        if (!Files.exists(file)) return null;
        String[] p = Files.readString(file, StandardCharsets.UTF_8).split(";", 4);
        if (p.length < 4) return null;
        return Wire.encodeStore(entry.chunkId, Integer.parseInt(p[0]), p[1], p[2], p[3]);
    }

    private void onReplicaMessage(String authReplicaId, String raw) {
        try {
            String[] p = Wire.decode(raw);
            switch (p[0]) {
                case "HB" -> {
                    if (p.length < 4 || !authReplicaId.equals(p[1])) return;
                    long usados = Long.parseLong(p[2]);
                    long quota = Long.parseLong(p[3]);
                    long vMan = p.length >= 5 ? Long.parseLong(p[4]) : 0L;
                    registry.onHeartbeat(authReplicaId, usados, quota, vMan, this::logEvent);
                }
                case "INVENTARIO" -> {
                    if (p.length < 2 || !authReplicaId.equals(p[1])) return;
                    List<String> ids = new ArrayList<>();
                    if (p.length >= 5 && !p[4].isBlank()) {
                        ids.addAll(Arrays.asList(p[4].split(",")));
                    } else if (p.length == 3 && !p[2].isBlank()) {
                        ids.addAll(Arrays.asList(p[2].split(",")));
                    }
                    reconciler.onInventario(authReplicaId, ids);
                }
                case "ACK" -> {
                    if (p.length < 4) return;
                    String msgId = p[1], chunkId = p[2], sha = p[3];
                    if (!authReplicaId.equals(msgId)) {
                        logEvent("ACK-REJEITADO", chunkId + " " + msgId + " id-ligacao(" + authReplicaId + ")");
                        return;
                    }
                    Catalog.EntradaCatalogo entry = catalog.get(chunkId);
                    Set<String> pending = pendingTargets.get(chunkId);
                    if (entry == null || pending == null || !pending.contains(authReplicaId)) {
                        logEvent("ACK-REJEITADO", chunkId + " " + authReplicaId + " store-nao-enviado");
                        return;
                    }
                    if (!chunkId.equalsIgnoreCase(sha)) {
                        pending.remove(authReplicaId);
                        if (repairTargets.remove(chunkId + "|" + authReplicaId)) reconciler.decReparacoes();
                        registry.libertar(chunkId, authReplicaId, entry.tamanho);
                        logEvent("ACK-REJEITADO", chunkId + " " + authReplicaId + " hash-invalido");
                        return;
                    }
                    pending.remove(authReplicaId);
                    if (repairTargets.remove(chunkId + "|" + authReplicaId)) reconciler.decReparacoes();
                    registry.confirmarReserva(chunkId, authReplicaId, entry.tamanho);
                    int quorum = Wire.quorumDuravel(currentR.get());
                    boolean durableNow = catalog.confirmar(chunkId, authReplicaId, quorum);
                    logEvent("ACK", chunkId + " " + authReplicaId);
                    if (durableNow) logEvent("DURAVEL", chunkId);
                }
                case "QUOTA" -> {
                    if (p.length < 3) return;
                    String chunkId = p[2];
                    Catalog.EntradaCatalogo entry = catalog.get(chunkId);
                    Set<String> pending = pendingTargets.get(chunkId);
                    if (entry != null && pending != null && pending.remove(authReplicaId)) {
                        if (repairTargets.remove(chunkId + "|" + authReplicaId)) reconciler.decReparacoes();
                        registry.libertar(chunkId, authReplicaId, entry.tamanho);
                        logEvent("QUOTA", chunkId + " " + authReplicaId);
                    }
                }
                case "DATA" -> recovery.onDataResposta(p);
                case "MANIFESTO" -> recovery.onManifestoResposta(authReplicaId, p);
                case "POSSE" -> {
                    if (p.length >= 4) reconciler.onPosseResposta(authReplicaId, p[2], p[3]);
                }
            }
        } catch (Exception e) {
            logEvent("ERRO", "Erro ao tratar mensagem de réplica " + authReplicaId + ": " + e.getMessage());
        }
    }

    @Override
    public void onReady(ReadyEvent event) {
        Guild guild = event.getJDA().getGuildById(guildId);
        if (guild == null) return;
        if (!registerCommands) {
            System.out.println("LeaderBot online no servidor '" + guild.getName() + "' (usa --register para registar comandos).");
            return;
        }
        guild.updateCommands().addCommands(
                Commands.slash("registar", "Regista uma entrada no arquivo")
                        .addOption(OptionType.STRING, "texto", "Texto a registar", true),
                Commands.slash("estado", "Consulta o estado atual do líder e das réplicas"),
                Commands.slash("config", "Configura parâmetros do sistema")
                        .addSubcommands(
                                new SubcommandData("r", "Define o fator de replicação r")
                                        .addOption(OptionType.STRING, "n", "Número de réplicas (inteiro > 0)", true)
                        ),
                Commands.slash("recuperar", "Recupera registos num intervalo de sequência")
                        .addOption(OptionType.INTEGER, "de", "Número de sequência inicial (>= 1)", true)
                        .addOption(OptionType.INTEGER, "ate", "Número de sequência final (>= de)", true),
                Commands.slash("replica-token", "Gera um token de associação para uma nova réplica"),
                Commands.slash("replica-remover", "Remove uma réplica registada")
                        .addOption(OptionType.STRING, "id", "Identificador da réplica", true),
                Commands.slash("rajada", "Envia uma rajada de registos de teste")
                        .addOption(OptionType.INTEGER, "n", "Número de mensagens a enviar (> 0)", true)
                        .addOption(OptionType.INTEGER, "intervaloms", "Intervalo em milissegundos (>= 0)", true)
        ).queue(cmds -> System.out.println("LeaderBot online! " + cmds.size() + " comandos registados."));
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        String command = event.getName();
        if (ADMIN_COMMANDS.contains(command) && !hasAdminRole(event.getMember())) {
            event.reply("Permissão negada: apenas membros com o papel `" + ADMIN_ROLE + "` podem executar `/" + command + "`.")
                    .setEphemeral(true).queue();
            return;
        }
        switch (command) {
            case "registar" -> handleRegistar(event);
            case "estado" -> handleEstado(event);
            case "config" -> handleConfig(event);
            case "recuperar" -> handleRecuperar(event);
            case "replica-token" -> handleReplicaToken(event);
            case "replica-remover" -> handleReplicaRemover(event);
            case "rajada" -> handleRajada(event);
            default -> event.reply("Comando desconhecido").setEphemeral(true).queue();
        }
    }

    private void handleRegistar(SlashCommandInteractionEvent event) {
        String texto = event.getOption("texto").getAsString();
        try {
            Chunk.LogEntry entry = ingestRecord(event.getUser().getName(), event.getChannel().getName(), texto);
            event.reply("Registado com **LSN " + entry.lsn + "** (persistido em `registos.log`).").queue();
        } catch (Exception e) {
            event.reply("Erro ao registar: " + e.getMessage()).setEphemeral(true).queue();
        }
    }

    private void handleEstado(SlashCommandInteractionEvent event) {
        int rTarget = currentR.get();
        int quorum = Wire.quorumDuravel(rTarget);
        List<ReplicaRegistry.ReplicaInfo> reps = registry.all();
        List<Catalog.EntradaCatalogo> chunks = catalog.all();

        long selados = chunks.stream().filter(c -> "SELADO".equals(c.estado)).count();
        long duraveis = chunks.stream().filter(c -> "DURAVEL".equals(c.estado)).count();
        long menosR = 0, igualR = 0, maisR = 0;
        for (Catalog.EntradaCatalogo c : chunks) {
            int n = catalog.copiasNaoMortas(c.chunkId, registry);
            if (n < rTarget) menosR++;
            else if (n == rTarget) igualR++;
            else maisR++;
        }

        StringBuilder sb = new StringBuilder();
        sb.append("**Estado do Líder** | R = `").append(rTarget)
          .append("` | Quórum = `").append(quorum)
          .append("` | Manifesto = `v").append(catalog.getVersaoManifesto())
          .append("` | Reparações em curso = `").append(reconciler.getReparacoesEmCurso()).append("`\n");
        sb.append("Chunks: `SELADO = ").append(selados)
          .append("` | `DURAVEL = ").append(duraveis)
          .append("` | `<R = ").append(menosR)
          .append("` | `=R = ").append(igualR)
          .append("` | `>R = ").append(maisR).append("`\n");

        if (reps.isEmpty()) {
            sb.append("_Nenhuma réplica registada._");
        } else {
            for (ReplicaRegistry.ReplicaInfo r : reps) {
                long nChunksCat = chunks.stream().filter(c -> c.replicas.contains(r.id)).count();
                double pct = r.quota > 0 ? (100.0 * r.usedBytes / r.quota) : 0.0;
                sb.append(String.format("• **%s** [%s] — %d / %d bytes (%.1f%%) | manifesto: v%d | chunks: %d\n",
                        r.id, r.monitor.getState(), r.usedBytes, r.quota, pct, r.versaoManifesto, nChunksCat));
            }
        }
        event.reply(sb.toString()).queue();
    }

    private void handleConfig(SlashCommandInteractionEvent event) {
        if ("r".equals(event.getSubcommandName())) {
            try {
                int novoR = Integer.parseInt(event.getOption("n").getAsString().trim());
                if (novoR <= 0) {
                    event.reply("Erro: `n` deve ser > 0.").setEphemeral(true).queue();
                    return;
                }
                Wire.R = novoR;
                currentR.set(novoR);
                logEvent("CONFIG", "R=" + novoR);
                event.reply("Fator de replicação **R** alterado para **`" + novoR + "`** (o reconciliador vai convergir).").queue();
            } catch (NumberFormatException e) {
                event.reply("Erro: valor inteiro inválido.").setEphemeral(true).queue();
            }
        }
    }

    private void handleRecuperar(SlashCommandInteractionEvent event) {
        long de = event.getOption("de").getAsLong();
        long ate = event.getOption("ate").getAsLong();
        if (de < 1 || ate < de) {
            event.reply("Erro: intervalo inválido (`1 <= de <= ate`).").setEphemeral(true).queue();
            return;
        }
        event.deferReply().queue();
        CompletableFuture.runAsync(() -> {
            List<String> usadas = new ArrayList<>(), falhas = new ArrayList<>(), emFalta = new ArrayList<>();
            List<Chunk.LogEntry> regs = recovery.recuperar(de, ate, usadas, falhas, emFalta);

            StringBuilder header = new StringBuilder();
            header.append("**Recuperação [").append(de).append(" .. ").append(ate).append("]** — ")
                  .append(regs.size()).append(" registos\n");
            header.append("• Réplicas usadas: `").append(usadas.isEmpty() ? "nenhuma" : String.join(", ", usadas)).append("`\n");
            header.append("• Falhas de integridade: `").append(falhas.isEmpty() ? "0" : String.join(", ", falhas)).append("`\n");
            if (!emFalta.isEmpty()) header.append("• **LSN em falta:** `").append(String.join(", ", emFalta)).append("`\n");

            StringBuilder corpo = new StringBuilder();
            for (Chunk.LogEntry r : regs) {
                corpo.append("LSN=").append(r.lsn).append(" [").append(r.autor).append("]: ").append(r.textoClaro()).append("\n");
            }

            if (header.length() + corpo.length() <= 1900) {
                event.getHook().sendMessage(header + (corpo.isEmpty() ? "_Sem registos no intervalo._" : "```\n" + corpo + "```")).queue();
            } else {
                event.getHook().sendMessage(header.toString())
                        .addFiles(FileUpload.fromData(corpo.toString().getBytes(StandardCharsets.UTF_8),
                                "recuperado-" + de + "-" + ate + ".txt")).queue();
            }
        });
    }

    private void handleReplicaToken(SlashCommandInteractionEvent event) {
        String token = hub.gerarToken();
        event.reply("Token de uso único gerado (válido por 10 minutos):\n`" + token + "`\n" +
                "Arranque da réplica:\n`java -cp target/classes tpf.ReplicaService <id> ws://localhost:" + Wire.PORTO + " <quotaBytes> " + token + "`")
                .setEphemeral(true).queue();
    }

    private void handleReplicaRemover(SlashCommandInteractionEvent event) {
        String id = event.getOption("id").getAsString().trim();
        if (registry.removeReplica(id)) {
            hub.disconnectReplica(id);
            logEvent("REMOVIDO", "Réplica removida: " + id);
            event.reply("Réplica **" + id + "** removida e desligada.").queue();
        } else {
            event.reply("Réplica **" + id + "** não encontrada.").setEphemeral(true).queue();
        }
    }

    private void handleRajada(SlashCommandInteractionEvent event) {
        long n = event.getOption("n").getAsLong();
        long intervaloMs = event.getOption("intervaloms").getAsLong();
        event.reply("Rajada iniciada: **" + n + "** registos com intervalo de **" + intervaloMs + " ms**.").queue();
        scheduler.execute(() -> {
            for (int i = 1; i <= n; i++) {
                try {
                    ingestRecord("rajada", ARCHIVE_CHANNEL, "registo-sintetico-" + i + "-" + UUID.randomUUID());
                    if (intervaloMs > 0 && i < n) Thread.sleep(intervaloMs);
                } catch (Exception e) {
                    logEvent("ERRO", "Erro na rajada: " + e.getMessage());
                    break;
                }
            }
        });
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        if (event.getAuthor().isBot() || !event.isFromGuild()) return;
        if (!ARCHIVE_CHANNEL.equals(event.getChannel().getName())) return;
        try {
            Chunk.LogEntry entry = ingestRecord(
                    event.getAuthor().getName(), event.getChannel().getName(), event.getMessage().getContentDisplay());
            event.getMessage().reply("Registado com **LSN " + entry.lsn + "**.").queue();
        } catch (Exception e) {
            logEvent("ERRO", "Erro ao registar mensagem: " + e.getMessage());
        }
    }

    private boolean hasAdminRole(Member member) {
        return member != null && member.getRoles().stream().anyMatch(r -> ADMIN_ROLE.equals(r.getName()));
    }
}