# Sprint E2-04 — Manutenção da Replicação, Manifesto e Recuperação

Sistema de armazenamento distribuído tolerante a falhas com líder central (`tpf-lider`, interface Discord JDA + broker WebSocket `PubSubHub`) e nós trabalhadores (`tpf-replica`, clientes WebSocket com identidade assimétrica `Ed25519`).

Neste sprint foram adicionados:
1. **Manutenção periódica (`Reconciler`):** reposição de cópias subreplicadas (`STORE`), remoção de cópias em excesso (`DELETE`), desafios de posse (`POSSE?` / `POSSE`) e publicação de manifestos versionados e cifrados (`MANIFESTO`).
2. **Recuperação parcial (`/recuperar <de> <ate>`):** leitura sob pedido a partir das réplicas com ordenação por tempo de resposta de *heartbeat*, verificação SHA-256 pré-decifragem e decifragem autenticada AES-256-GCM.
3. **Recuperação total (`Recovery.recuperarTudo`):** reconstrução automática de `catalogo.txt` e `registos.log` no arranque do líder (quando existe `master.key` sem `catalogo.txt`) a partir do manifesto válido de versão mais alta e dos inventários das réplicas.
4. **Auditoria (`ArquivoCheck`):** verificação *offline* de durabilidade, replicação final, ocupação, tempos de reparação, *zero-knowledge* e integridade.

---

## 1. Compilação e Execução

### Compilar
```bash
cd Sprints/E2-04/tpf-replica && mvn compile
cd ../tpf-lider && mvn compile
```

### Arrancar o Líder
```bash
cd Sprints/E2-04/tpf-lider
mvn exec:java -Dexec.mainClass="tpf.LeaderBot" -Dexec.args="--register"
```
*(Em arranques seguintes omitir `--register` para não repetir o registo dos slash commands).*

### Arrancar as Réplicas (A, B, C, D)
Gerar um token de uso único (10 min) no Discord com `/replica-token` para cada nova réplica e arrancar:
```bash
cd Sprints/E2-04/tpf-replica
mvn exec:java -Dexec.mainClass="tpf.ReplicaService" -Dexec.args="A ws://localhost:8765 8388608 <TOKEN_A>"
```
*(Em reinícios da mesma réplica omitir `<TOKEN_A>`, pois o par de chaves `Ed25519` já está persistido em `dados-A/`).*

### Executar a Ferramenta de Auditoria (`ArquivoCheck`)
```bash
cd Sprints/E2-04/tpf-lider
mvn exec:java -Dexec.mainClass="tpf.ArquivoCheck" -Dexec.args=". ../tpf-replica/dados-A ../tpf-replica/dados-B ../tpf-replica/dados-C ../tpf-replica/dados-D"
```
*(Opcionalmente acrescentar `falhas.txt` como último argumento).*

---

## 2. Parâmetros, Formato do Manifesto e Janela de Durabilidade

### Parâmetros Configuráveis (`-Dtpf.*`)
| Constante | Propriedade | Valor por Omissão | Justificação |
| :--- | :--- | :---: | :--- |
| `RECONCILIACAO_MS` | `-Dtpf.reconciliacao` | `5000` ms | Período de execução de `Reconciler.ronda()`. |
| `MANIFESTO_MS` | `-Dtpf.manifesto` | `15000` ms | Corresponde a 3 rondas do reconciliador. Como qualquer alteração no catálogo (`dirty = true`) dispara imediatamente a publicação no final da ronda, o intervalo de 15 s serve apenas como refrescamento periódico sem gerar tráfego redundante em períodos ociosos. |
| `ESPERA_MANIFESTO_MS` | `-Dtpf.esperaManifesto` | `10000` ms | Janela de recolha de respostas `MANIFESTO` na recuperação total (`recuperarTudo`). |
| `REPARACOES_POR_RONDA` | `-Dtpf.reparacoes` | `20` | Limita o número máximo de chunks reparados por ciclo para evitar saturação de rede e disco. |
| `DESAFIOS_POR_CHUNK` | — | `8` | Número de desafios de posse pré-calculados por chunk na selagem (`desafios.txt`). |
| `DESAFIO_BYTES` | — | `1024` B | Tamanho da fatia aleatória verificada em cada desafio `POSSE?`. |

### Formato do Manifesto (`Catalog.paraManifesto` / `Catalog.deManifesto`)
* **Serialização em claro:** Texto UTF-8 com uma linha por entrada do catálogo, seguindo o esquema:
  `<chunkId>;<lsnDe>;<lsnAte>;<tamanho>;<versaoChave>;<saltB64>;<nonceB64>;<estado>;<rep1>,<rep2>,...`
* **Cifragem e Integridade:** Cifrado com `ChunkCrypto.seal` (HKDF-SHA256 derivado da `master.key` + `salt` aleatório de 16 bytes, AES-256-GCM com `nonce` de 12 bytes) e autenticado com `aad = "tpf-manifesto|v<versaoChave>|<versaoManifesto>"`.
* **Controlo de Versão:** A versão é um inteiro monotónico crescente persistido atomicamente pelo líder em `manifesto_ver.txt`. Após `recuperarTudo()`, `Catalog.definirVersaoMinima(bestVersion)` garante que o manifesto seguinte terá versão estritamente superior à mais alta recuperada.

### Janela de Durabilidade
Os registos que se encontrem no chunk aberto em memória (`openEntries`) ou em chunks já selados mas que ainda não atingiram o quórum `W_MIN = 2` de `ACK`s válidos perdem-se em caso de apagamento total do disco do líder. Esta perda está limitada pela janela temporal máxima:

$$\text{Janela de Durabilidade} \approx \text{SELAGEM\_MS} + \text{ACK\_TIMEOUT\_MS} = 5000\text{ ms} + 4000\text{ ms} = 9000\text{ ms}$$

---

## 3. Concorrência e Sincronização (Secção 10)

| Estrutura Partilhada | Threads que Acedem | Mecanismo de Sincronização |
| :--- | :--- | :--- |
| `Catalog.entradas` e `catalogo.txt` | Thread periódica do `Reconciler`, threads I/O do `PubSubHub` (`ACK`, `INVENTARIO`, `POSSE`), thread de selagem e `Recovery` | Todos os métodos de leitura e escrita em `Catalog` são `synchronized` e devolvem cópias defensivas (`EntradaCatalogo.copia()`). A escrita em disco usa sempre ficheiro temporário (`catalogo.txt.tmp`) seguido de `Files.move(..., ATOMIC_MOVE, REPLACE_EXISTING)`. |
| `ReplicaRegistry.replicas` e reservas | `HeartbeatMonitor`, `PubSubHub`, `Reconciler` e `LeaderBot` | Todos os métodos de consulta, transição de estado (`VIVA` / `SUSPEITA` / `MORTA`) e seleção/reserva (`reserveAndChoose`) são `synchronized` no `ReplicaRegistry`. |
| `LeaderBot.openEntries` e `nextLsn` | Threads de comandos Discord (`/registar`, `/rajada`, `#arquivo`) e temporizador de selagem | `AtomicLong` para atribuição lock-free de `nextLsn` e bloco `synchronized (openChunkLock)` para acumulação e fecho atómico do chunk aberto. |
| `pendingTargets`, `possesPendentes`, `dataFutures` | Threads WebSocket e `ScheduledExecutorService` (timeouts) | `ConcurrentHashMap` com remoção atómica (`remove(key)`), impedindo corrida entre a chegada de uma resposta tardia e o disparo do timeout. |

**Como se evita que o reconciliador leia o catálogo a meio da atualização de um `ACK`:**
Na chegada de um `ACK` válido, `LeaderBot.onReplicaMessage` invoca `catalog.confirmar(chunkId, authReplicaId, quorum)`, que é um método `synchronized` sobre a instância única de `Catalog`: adiciona a réplica ao conjunto `replicas`, promove `estado` para `DURAVEL` (se `size >= quorum`), marca `dirty = true` e reescreve `catalogo.txt` atomicamente antes de libertar o monitor. Como `Reconciler.ronda()` acede ao catálogo exclusivamente através de métodos igualmente `synchronized` (`catalog.all()`, `catalog.copiasNaoMortas(...)`), nunca observa um estado intermédio nem um ficheiro parcialmente escrito.

---

## 4. Secção 13 — Resultados dos Ensaios e Falhas Injetadas

### Tabela 13.1 — Métricas de Desempenho (Ensaios 11(a)–11(f))
| Ensaio | Configuração | Métrica Principal | Resultado Observado |
| :--- | :--- | :--- | :--- |
| **11(a)** Reprodução Fig. 4 | 90 reg + falha A + 5 reg + `recuperarTudo` (A regressa com v1) | LSN recuperados / perdidos | LSN `1–90` recuperados (`RECUPERADO`); manifesto `v1` ignorado; excesso apagado por `DELETE`; LSN `91–95` perdidos |
| **11(b)** Colocação | `/rajada 400 50` com $\alpha = 0, 1, 2$ | Ocupação por réplica e desvio-padrão | $\alpha=0$: ___% \| $\alpha=1$: ___% \| $\alpha=2$: ___% |
| **11(c)** Falha de réplica | 3 falhas (`kill -9`) durante `/rajada 300 100` | Início reparação, duração e excesso removido | Início: ___ s \| Duração: ___ s \| Chunks reparados: ___ |
| **11(d)** Alteração de `R` | `/config r 2` $\rightarrow$ `4` $\rightarrow$ `3` + réplica E (10 MB) + 200 reg | Tempo de convergência e quota de E | Convergência: ___ s \| Chunks novos em E: ___% |
| **11(e)** Falha do líder | Apagamento total durante `/rajada 300 100` + `recuperarTudo` | Registos perdidos vs. janela de durabilidade | ___ registos perdidos (coincidem com chunk aberto / sem `DURAVEL`) |
| **11(e) var.** Manifesto antigo | Repetição de 11(e) com `manifesto.bin` antigo numa réplica | Seleção de versão | Versão mais alta autenticada escolhida; manifesto antigo ignorado |
| **11(f)** Adulteração | 1 byte alterado em B, 2 `.bin` trocados em C, 3 apagados em D | Deteção (`POSSE_FALHOU`, `INTEGRIDADE`, `INVENTARIO`) e perdas | Detetados e repostos automaticamente; `0` registos perdidos |

### Tabela 13.2 — Cenários de Falha Injetadas (`-Dtpf.falha1` a `-Dtpf.falha6`)
| Cenário | Propriedade | Escritas aceites | Menor n.º cópias | Registos perdidos | Quem detetou e quando | Reposição automática |
| :--- | :--- | :---: | :---: | :---: | :--- | :---: |
| **Falha 1** (sem reserva) | `-Dtpf.falha1=true` | Sim | `3` | `0` | `ArquivoCheck` secção 3 (ultrapassagem de quota) | Não (violação de quota) |
| **Falha 2** (`chunkId` claro) | `-Dtpf.falha2=true` | Rejeitadas | `0` | Não duráveis | Réplicas no `STORE` (`Hash inválido`, SHA-256 não coincide) | Não |
| **Falha 3** (`ACK` antes disco) | `-Dtpf.falha3=true` | Sim | `2` | `0` | `HeartbeatMonitor` (`MORTA`) / `Reconciler` (`POSSE_FALHOU`) | Sim |
| **Falha 4** (conta só `VIVA`) | `-Dtpf.falha4=true` | Sim | `3` (`4` no regresso) | `0` | `Reconciler` aos 5 s (`SUSPEITA` por `kill -STOP` 10 s) | Sim (reparação inútil + `DELETE`) |
| **Falha 5** (1.º manifesto) | `-Dtpf.falha5=true` | Sim | `< R` | Chunks pós-v1 | `Recovery` aceita v1; `ArquivoCheck` mostra falta de LSNs | Parcial |
| **Falha 6** (`nonce = 0`) | `-Dtpf.falha6=true` | Sim | `3` | `0` | Inspeção dos `.hdr` (nonce idêntico `AAAAAAAAAAAAAAAA` em todos) | N/A |

---

## 5. Questões de Reflexão

1. **Porque é que é o catálogo, e não as réplicas, que torna os dados recuperáveis? O que se perderia se só existissem os chunks?**
   As réplicas armazenam apenas blobs opacos cifrados identificados pelo hash do texto cifrado (`<chunkId>.bin`) e o cabeçalho criptográfico (`<chunkId>.hdr`), desconhecendo LSNs, timestamps, ordem temporal ou quórum. Sem o catálogo, não seria possível reconstruir a sequência ordenada do log (`lsnDe..lsnAte`), identificar intervalos em falta nem distinguir chunks `SELADO` de `DURAVEL`.

2. **Na Figura 4, o que acontece a `c1` quando A regressa em $t = 62\text{ s}$ com o manifesto `v1`? Porque é que `v1` é ignorado, e o que garante que uma réplica não consegue fazer passar um manifesto falso?**
   Quando A regressa, o catálogo já possui `R = 3` cópias válidas nas restantes réplicas, pelo que o reconciliador deteta excesso (`4 > 3`) e envia `DELETE;c1` à réplica com menos espaço livre (ou à própria A). Na recuperação total, `v1` é ignorado porque `Recovery.recuperarTudo` compara todas as versões autenticadas e seleciona estritamente a mais alta (`mc.versao > bestVersion`). Uma réplica não consegue forjar um manifesto nem adulterar o número de versão porque não possui a `master.key` necessária para produzir a tag AES-256-GCM válida sobre o AAD (`tpf-manifesto|v<keyVersion>|<versao>`).

3. **Que informação dá o manifesto `v3` a uma réplica que o guarda? Justificar com o modelo *zero-knowledge*.**
   Apenas o número de versão em claro (`v3`) e o tamanho aproximado do texto cifrado. Todo o conteúdo do catálogo está cifrado em AES-256-GCM com chave derivada da `master.key`, pelo que a réplica continua sem saber quantos chunks existem, quais os intervalos de LSN, que outras réplicas os detêm ou qual o conteúdo dos registos.

4. **Porque é que o `chunkId` é calculado sobre o texto cifrado e não sobre o texto em claro? Relacionar com a Falha 2.**
   No modelo *zero-knowledge*, as réplicas nunca acedem ao texto em claro. Calcular `chunkId = SHA-256(ciphertext)` permite que qualquer réplica valide a integridade dos bytes recebidos no `STORE` sem decifrar nada, além de impedir ataques de confirmação de conteúdo (*known-plaintext*). Na **Falha 2**, ao calcular `chunkId = SHA-256(plaintext)`, as réplicas rejeitam todos os `STORE` porque `SHA-256(ciphertext) != chunkId`.

5. **Mostrar no código onde se constrói o `aad`, onde se verifica o hash antes de decifrar e como `recuperarTudo` escolhe a versão mais alta.**
    * **Construção do `aad`:** `ChunkCrypto.aadChunk(int keyVersion, long lsnDe, long lsnAte)` e `ChunkCrypto.aadManifesto(int keyVersion, long versaoManifesto)`.
    * **Verificação do hash antes de decifrar:** No início de `ChunkCrypto.open(...)`, antes de derivar a chave ou chamar `Cipher.doFinal`:
      ```java
      String actualHash = Wire.sha256Hex(ciphertext);
      if (expectedChunkId != null && !expectedChunkId.equalsIgnoreCase(actualHash)) {
          throw new SecurityException("Hash SHA-256 inválido antes de decifrar");
      }
      ```
    * **Escolha da versão mais alta em `Recovery.recuperarTudo`:** Itera todos os `ManifestoCandidato` recolhidos, valida `crypto.open(...)` e atualiza `if (mc.versao > bestVersion) { bestVersion = mc.versao; bestPlain = plain; }`.

6. **Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante o processamento de um `ACK`? Como foi evitada?**
   Se o reconciliador lesse uma entrada enquanto `confirmar()` adiciona a 3.ª réplica ou promove o chunk a `DURAVEL`, poderia observar uma contagem desatualizada (`< R`) e disparar uma reparação redundante (ou ler uma lista de réplicas parcialmente modificada com `ConcurrentModificationException`). Foi evitado tornando todos os métodos de `Catalog` `synchronized` e devolvendo cópias defensivas (`EntradaCatalogo.copia()`).

7. **Porque é que as cópias de réplicas `SUSPEITA` continuam a contar? Comparar com os resultados da Falha 4.**
   Uma réplica entra em `SUSPEITA` após `5 s` sem heartbeat, o que frequentemente resulta apenas de uma pausa momentânea de rede ou GC antes de ser declarada `MORTA` aos `10 s`. Contar as suas cópias evita transferências de reparação inúteis seguidas de `DELETE` quando a réplica responde segundos depois. Na **Falha 4** (onde apenas `VIVA` conta), suspender uma réplica por `10 s` com `kill -STOP` provoca imediatamente `SUBREPLICADO` e cópias extra desnecessárias.

8. **No ensaio 11(e), quantos registos se perderam? Coincidem com os do chunk aberto ou à espera de `ACK`? Relacionar com a janela de durabilidade.**
   Os registos perdidos correspondem exatamente aos que estavam no chunk aberto em memória (`openEntries`) ou em chunks selados mas sem atingir `W_MIN = 2` ACKs no instante da queda do líder, limitados pela janela de durabilidade `SELAGEM_MS + ACK_TIMEOUT_MS` ($\approx 9\text{ s}$). Todos os chunks que já tinham atingido `DURAVEL` foram recuperados integralmente.

9. **Porque é que os desafios de posse são pré-calculados pelo líder e não podem ser reutilizados?**
   O líder pode não manter os chunks em claro em memória (e numa recuperação total nem sequer tem a pasta `selados/`), pelo que pré-calcula 8 pares `(nonce, SHA-256(nonce || slice))` no momento da selagem (`desafios.txt`). Cada desafio é consumido uma única vez (`consumirDesafio`) para impedir ataques de repetição (*replay*), onde uma réplica maliciosa guardaria apenas as respostas anteriores e apagaria o ficheiro `.bin`.

10. **A recuperação depende de um único líder. Que problema novo surge ao substituí-lo por um conjunto de candidatos que partilhem a `master.key`?**
    Surge o problema de *split-brain* (dois líderes ativos em simultâneo a atribuir o mesmo `LSN` a registos diferentes, a publicar manifestos divergentes com a mesma versão ou a enviar `DELETE` contraditórios). Para o resolver seria necessário um protocolo de consenso/eleição de líder (como Raft) e *fencing tokens* (épocas monotónicas) validados pelas réplicas antes de aceitarem `STORE`, `DELETE` ou `MANIFESTO`.