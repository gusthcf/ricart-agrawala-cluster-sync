# Cluster Sync — Exclusão Mútua Distribuída com Ricart–Agrawala

Trabalho Prático 2 da disciplina de **Sistemas Distribuídos** — UFOP.

Implementação de **exclusão mútua distribuída** com o algoritmo **Ricart–Agrawala**,
tolerante a falhas de peers. Um cluster de 5 processos coordenadores (*Cluster Sync*)
garante que apenas um cliente por vez acesse um recurso compartilhado (**Recurso R**),
mesmo que parte do cluster fique indisponível durante a execução.

A comunicação é feita por **sockets TCP** com mensagens em **JSON**, e cada processo
roda em seu próprio contêiner **Docker**.

---

## Arquitetura

```
   Client_A ─┐                       ┌─ sync_peer_1 (12345) ─┐
   Client_B ─┤                       ├─ sync_peer_2 (12346) ─┤
   Client_C ─┼── REQUEST (TCP/JSON) ─┼─ sync_peer_3 (12347) ─┼── malha completa
   Client_D ─┤   com failover em     ├─ sync_peer_4 (12348) ─┤   REQUEST_CLUSTER
   Client_E ─┘   anel circular       └─ sync_peer_5 (12349) ─┘   OK / RELEASE
                                                │
                                                └──> Recurso R (seção crítica)
```

- **5 peers do Cluster Sync** (`cluster_sync_app/cluster_sync_peer.py`) — formam uma malha
  totalmente conectada e decidem entre si quem entra na seção crítica.
- **5 clientes** (`client_app/client.py`) — cada um começa por um peer diferente e faz de
  10 a 50 requisições de acesso ao Recurso R.
- **Recurso R** — a seção crítica protegida pelo algoritmo.

## Como o algoritmo funciona

1. **Requisição do cliente** — o cliente envia `REQUEST` com `client_id` e `timestamp`
   ao seu peer e mantém o socket aberto aguardando a resposta.
2. **Broadcast no cluster** — o peer que recebeu vira o *gerenciador* daquela requisição:
   coloca a tupla `(timestamp, client_id, peer_id)` na fila ordenada, registra a requisição
   em `managed_requests` com `ok_count = 1` (o próprio voto) e envia `REQUEST_CLUSTER`
   a todos os peers ativos.
3. **Decisão de cada peer** — ao receber `REQUEST_CLUSTER`, o peer insere a requisição na
   sua fila ordenada e responde:
   - `OK` **imediato**, se não tem nenhuma requisição própria pendente com prioridade maior;
   - **OK adiado** (`deferred_oks`), caso contrário.

   A prioridade é a ordem lexicográfica da tupla `(timestamp, client_id, peer_id)`, de modo
   que empates de timestamp são desempatados de forma determinística e igual em todos os peers.
4. **Entrada na seção crítica** — o gerenciador entra quando acumula `ok_count >= nº de peers
   ativos` **e** sua requisição é a primeira da fila. A seção crítica roda em uma thread
   separada e, ao final, o peer responde `COMMITTED` ao cliente pelo socket original.
5. **Liberação** — ao sair, o peer envia `RELEASE` para todo o cluster (para que todos removam
   a requisição de suas filas) e dispara todos os `OK` que havia adiado.

### Tolerância a falhas

Esta é a principal diferença em relação ao Ricart–Agrawala clássico, que trava
indefinidamente se um único peer cair.

- **Detecção** — toda falha de envio (`ConnectionRefused`, timeout, `OSError`) chama
  `handle_peer_failure()`, que remove o peer de `active_cluster_members`.
- **Quórum dinâmico** — o número de OKs exigido é `len(active_cluster_members)`, recalculado
  a cada verificação. Assim, ao detectar uma falha o peer reavalia imediatamente se já pode
  entrar na seção crítica, em vez de esperar por um OK que nunca virá.
- **Failover no cliente** — o cliente conhece todos os peers via `CLUSTER_PEERS_LIST` e
  percorre um **anel circular**: se o peer atual não responde, tenta o próximo. Só desiste
  depois de dar uma volta completa sem sucesso.
- **Deduplicação** — se uma requisição com o mesmo `(timestamp, client_id)` já está na fila,
  o peer responde `PROCESSING` em vez de duplicá-la. Isso evita que o failover do cliente
  registre a mesma requisição duas vezes.

### Mensagens do protocolo

| Tipo              | Origem → Destino | Descrição                                              |
|-------------------|------------------|--------------------------------------------------------|
| `REQUEST`         | Cliente → Peer   | Pedido de acesso ao Recurso R, com timestamp           |
| `REQUEST_CLUSTER` | Peer → Peers     | Propagação do pedido para toda a malha                 |
| `OK`              | Peer → Peer      | Permissão de entrada na seção crítica                  |
| `RELEASE`         | Peer → Peers     | Aviso de saída da seção crítica; limpa a fila de todos |
| `READY_CHECK`     | Peer → Peer      | Verificação de prontidão durante o *bootstrap*         |
| `ACK_READY`       | Peer → Peer      | Resposta ao `READY_CHECK`                              |
| `COMMITTED`       | Peer → Cliente   | Acesso concedido e escrita concluída                   |
| `PROCESSING`      | Peer → Cliente   | Requisição duplicada, já enfileirada                   |

### Sincronização inicial

Antes de aceitar qualquer requisição de cliente, cada peer roda `check_cluster_readiness()`,
enviando `READY_CHECK` em laço até que **todos** os peers respondam. Só então o
`threading.Event` `peer_ready` é liberado. Isso impede que um cliente seja atendido com o
cluster ainda subindo. O `docker-compose.yml` reforça essa ordem com *healthchecks* e
`depends_on`.

---

## Estrutura do projeto

```
.
├── docker-compose.yml          # Orquestra 5 peers + 5 clientes na rede my_distributed_net
├── cluster_sync_app/
│   ├── cluster_sync_peer.py    # Peer do Cluster Sync (Ricart–Agrawala + tolerância a falhas)
│   └── Dockerfile
└── client_app/
    ├── client.py               # Cliente com failover circular entre os peers
    └── Dockerfile
```

## Requisitos

- [Docker](https://docs.docker.com/get-docker/)
- [Docker Compose](https://docs.docker.com/compose/)

Não há dependências Python externas — apenas a biblioteca padrão (`socket`, `threading`, `json`).

## Como executar

```bash
docker compose up --build
```

Acompanhar um serviço específico:

```bash
docker compose logs -f sync_peer_1
docker compose logs -f client_1
```

Derrubar tudo:

```bash
docker compose down
```

### Testando a tolerância a falhas

Com o sistema rodando, derrube um peer e observe os demais recalcularem o quórum e os
clientes migrarem para outro peer do anel:

```bash
docker compose stop sync_peer_3
```

Para trazê-lo de volta:

```bash
docker compose start sync_peer_3
```

## Configuração

Cada serviço é parametrizado por variáveis de ambiente no `docker-compose.yml`:

**Peers do Cluster Sync**

| Variável    | Descrição             | Exemplo  |
|-------------|-----------------------|----------|
| `PEER_ID`   | Identificador do peer | `Peer_1` |
| `PEER_PORT` | Porta TCP de escuta   | `12345`  |

**Clientes**

| Variável             | Descrição                                | Exemplo                                   |
|----------------------|------------------------------------------|-------------------------------------------|
| `CLIENT_ID`          | Identificador do cliente                 | `Client_A`                                |
| `CLUSTER_SYNC_HOST`  | Peer inicial                             | `sync_peer_1`                             |
| `CLUSTER_SYNC_PORT`  | Porta do peer inicial                    | `12345`                                   |
| `CLUSTER_PEERS_LIST` | Todos os peers, para o failover circular | `sync_peer_1:12345,sync_peer_2:12346,...` |

O número de acessos de cada cliente ao Recurso R é sorteado entre 10 e 50 em
`client_app/client.py` (`num_acessos`).

## Saída esperada

Nos logs é possível acompanhar o algoritmo em ação:

```
[Peer_1] Peer Peer_2 está pronto. (2/5)
[Peer_1] TODOS os peers estão online!
[Client_A]: Enviou solicitação 1 para sync_peer_1.
[Peer_1] Iniciando nova requisição para Client_A.
[Peer_1] Recebeu OK de Peer_2 para Client_A. Total: 3/5.
[Peer_1] *** SEÇÃO CRÍTICA INICIADA para Client_A ***
[Peer_1] Enviou COMMITTED para Client_A.
[Peer_1] *** SEÇÃO CRÍTICA LIBERADA ***
[Client_A]: Recebeu COMMITTED de sync_peer_1 para solicitação 1.
```

E, em caso de falha de um peer:

```
[Peer_2] DETECTOU FALHA: Peer Peer_3 removido. Membros ativos: 4.
[Client_C]: Falha ao comunicar com sync_peer_3: ConnectionRefusedError. Tentando próximo peer...
```

## Autores

- Gustavo Ferreira
- Gabriel Vilas Novas Sousa

## Licença

Projeto acadêmico, disponibilizado para fins educacionais.
