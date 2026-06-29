# NATS JetStream em .NET — Projeto de Exemplo

Exemplo funcional que acompanha o artigo *“Getting Started With NATS JetStream in .NET”* (Milan Jovanović, The .NET Weekly).

Demonstra uma **fila de trabalho durável** com NATS JetStream numa app ASP.NET Core:
publica jobs num endpoint Minimal API, processa-os num `BackgroundService` e faz **ack só depois** do efeito (entrega *at-least-once*).

```
POST /jobs ──> js.PublishAsync("jobs.work") ──> [ stream JOBS (work-queue, file) ] ──> JobWorker (consumer "workers") ──> processa ──> ack
```

## Core NATS vs JetStream

- **Core NATS** — pub/sub *fire-and-forget*. Se ninguém está a ouvir no momento, a mensagem perde-se. Bom para notificações, não para uma fila.
- **JetStream** — camada de persistência por cima. Captura as mensagens de um *subject* para um *stream* em disco, e um consumidor lê-as mais tarde, mesmo após reinício. É isto que transforma um *subject* numa **fila durável**.

## Pré-requisitos

- [.NET SDK 10](https://dotnet.microsoft.com/download) (o projeto tem como alvo `net10.0`)
- [Docker](https://www.docker.com/) (para o servidor NATS)

## Como executar

**1. Arrancar o servidor NATS com JetStream** (`-js` liga o JetStream, `-sd /data` persiste em disco):

```bash
docker compose up -d
```

Monitorização em http://localhost:8222 (ex.: http://localhost:8222/jsz para ver streams/consumers).

**2. Correr a aplicação:**

```bash
cd src/NatsJetStreamDemo
dotnet run
```

A app fica em `http://localhost:5107`. No arranque, o worker cria o stream `JOBS` e o consumer `workers`.

**3. Publicar um job:**

```bash
curl -i -X POST http://localhost:5107/jobs \
  -H "Content-Type: application/json" \
  -d '{ "payload": "send-welcome-email to bruno@example.com" }'
```

Resposta `202 Accepted`. Nos logs da app vês:

```
Processing job <guid>: send-welcome-email to bruno@example.com
Finished job <guid>
```

> Há também o ficheiro [src/NatsJetStreamDemo/NatsJetStreamDemo.http](src/NatsJetStreamDemo/NatsJetStreamDemo.http) com pedidos prontos para correr a partir do VS Code / Rider.

**4. Parar tudo:**

```bash
docker compose down          # mantém o volume (dados sobrevivem)
docker compose down -v       # remove também o volume
```

## Estrutura do projeto

| Ficheiro | Papel |
|----------|-------|
| [docker-compose.yml](docker-compose.yml) | Servidor `nats:2.14-alpine` com JetStream ligado e armazenamento em `/data` |
| [Program.cs](src/NatsJetStreamDemo/Program.cs) | Regista a ligação NATS + o `INatsJSContext` em DI e expõe o endpoint `POST /jobs` |
| [Workers/JobWorker.cs](src/NatsJetStreamDemo/Workers/JobWorker.cs) | `BackgroundService` que cria o stream/consumer e processa os jobs |
| [Models/Job.cs](src/NatsJetStreamDemo/Models/Job.cs) | A mensagem que viaja no stream (serializada para JSON automaticamente) |
| [Models/CreateJob.cs](src/NatsJetStreamDemo/Models/CreateJob.cs) | Corpo do pedido `POST /jobs` |

## Pacotes NuGet

```bash
dotnet add package NATS.Net
dotnet add package NATS.Extensions.Microsoft.DependencyInjection
```

`AddNatsClient` regista uma ligação multiplexada e com reconexão automática. Com o
`NatsClientDefaultSerializerRegistry` (o registry por omissão deste cliente), os
`record`/POCO são **serializados para JSON sem configuração extra** — confirmado neste exemplo.

## Conceitos-chave

### Retention (quando uma mensagem sai do stream)

- **Limits** (omissão) — guarda tudo até atingir limite de idade/tamanho/contagem. O stream é um log re-lível; ler **não** remove.
- **Workqueue** — remove a mensagem assim que um consumidor faz ack. O próprio stream **é** a fila; entrega por ordem de publicação (FIFO). *(usado aqui)*
- **Interest** — mantém a mensagem só enquanto houver consumidores interessados.

### Storage

- **File** — em disco, sobrevive a reinícios. *(usado aqui)*
- **Memory** — mais rápido, mas perde-se no reinício.

Para uma fila de trabalho: **Workqueue + File**.

### Ack depois do efeito (a regra que torna o JetStream fiável)

O worker **processa primeiro, faz ack depois**:

```csharp
await ProcessAsync(msg.Data, ct);          // o efeito (persistir resultado, etc.)
await msg.AckAsync(cancellationToken: ct); // só agora é que está "feito"
```

JetStream dá entrega **at-least-once**. Se o worker crashar antes do ack, a mensagem é
**reentregue**. O reverso é que um job pode correr mais do que uma vez — por isso, num
sistema real, **o handler tem de ser idempotente** (ex.: registar as mensagens já tratadas
e ignorar duplicados, na mesma transação do efeito).

### Consumidores concorrentes

Todas as instâncias da app partilham o mesmo consumer durável `workers`, por isso
**competem pelos jobs** e cada job corre uma vez. Escala na horizontal sem configuração extra.

## Verificado

Este exemplo foi testado ponta-a-ponta contra `nats:2.14.2`:

- `POST /jobs` → `202 Accepted`; o worker processa e faz ack.
- Stream `JOBS`: `retention=workqueue`, `storage=file`; mensagens com ack são removidas (ficam 0 no stream).
- Consumer `workers`: `ack_policy=explicit`, `ack_wait=30s`, `max_deliver=5`.

> **Nota de versão:** o artigo foi escrito numa versão anterior do cliente. No `NATS.Net 2.8.2`,
> `NatsBuilder.ConfigureOptions(Func<NatsOpts, NatsOpts>)` está marcado como *obsolete*
> (a build dá 1 warning, inofensivo). O substituto recomendado é
> `ConfigureOptions(ob => ob.Configure(b => b.Opts = b.Opts with { ... }))`. Mantive a forma
> do artigo por ser mais legível e idêntica ao código original.

## Referências

- Conceitos JetStream — https://docs.nats.io/nats-concepts/jetstream
- Cliente .NET — https://github.com/nats-io/nats.net
