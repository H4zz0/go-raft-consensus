# go-raft-consensus

[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/dl/)
[![Llicència](https://img.shields.io/badge/Llic%C3%A8ncia-MIT-yellow)](https://github.com/H4zz0/go-raft-consensus/blob/main/LICENSE)
[![Estat](https://img.shields.io/badge/Estat-actiu-brightgreen)](https://github.com/H4zz0/go-raft-consensus)
[![Arquitectura](https://img.shields.io/badge/Arquitectura-Raft-blue)](https://raft.github.io/)
[![Versió](https://img.shields.io/badge/Versi%C3%B3-1.0.0-orange)](https://github.com/H4zz0/go-raft-consensus/releases)

Implementació educativa en Go de la part d'**elecció de líder** de l'algorisme de consens Raft: tres estats (*follower*, *candidate*, *leader*), terminis d'elecció aleatoris i *heartbeats*. Els nodes s'executen com a goroutines i es comuniquen amb un transport en memòria basat en canals, de manera que tot el clúster es pot veure funcionar en un sol procés.

> **Abast.** No hi ha replicació del registre (*log*), ni persistència, ni transport de xarxa real. És una implementació del pla de control de Raft per entendre'n l'elecció de líder, no un clúster utilitzable en producció.

## Taula de continguts

1. [Descripció general](#descripció-general)
2. [Funcionalitats](#funcionalitats)
3. [Requisits](#requisits)
4. [Estructura del projecte](#estructura-del-projecte)
5. [El protocol](#el-protocol)
6. [Detalls tècnics](#detalls-tècnics)
7. [Instal·lació i execució](#instal·lació-i-execució)
8. [Configuració](#configuració)
9. [Limitacions conegudes](#limitacions-conegudes)
10. [Roadmap](#roadmap)
11. [Autor i llicència](#autor-i-llicència)

## Descripció general

Raft és un algorisme de consens dissenyat per ser fàcil d'entendre. Aquest projecte implementa només la primera fase: que els nodes d'un sistema distribuït es posin d'acord en qui és el líder.

Què cobreix:

- Com votem els nodes.
- Com s'incrementen els *terms* (mandats).
- Com afirma l'autoritat un líder amb *heartbeats*.
- Com es resolen els empats (*split votes*) amb terminis aleatoris.

## Funcionalitats

| Funcionalitat | Descripció |
|---|---|
| Màquina d'estats | Tres estats (`Follower`, `Candidate`, `Leader`) amb les transicions del paper de Raft |
| Terminis aleatoris | Cada espera d'elecció dura entre 300 i 600 ms, perquè els empats es resolguin sols |
| Heartbeats | El líder envia `MsgAppendEntries` buits cada 100 ms per evitar noves eleccions |
| Vots | Un vot per *term* i per node; majoria calculada com a `N/2 + 1` |
| Descens de líder | Qualsevol missatge amb un *term* superior fa que el node torni a ser *follower* |
| Transport desacoblat | El node només coneix la interfície `Transport`, de manera que es pot canviar el transport sense tocar la lògica |
| Simulació local | `cmd/raft-demo/main.go` arrenca un clúster de 3 nodes durant 10 segons |

## Requisits

| Component | Versió |
|---|---|
| Go | 1.22 o superior |

No té dependències externes: només la biblioteca estàndard.

## Estructura del projecte

```
go-raft-consensus/
|
+-- cmd/
|   +-- raft-demo/
|       +-- main.go          # Punt d'entrada: crea el clúster, el deixa córrer 10 s i l'atura
|
+-- internal/
|   +-- raft/
|       +-- node.go          # Lògica de Raft: estats, vots, heartbeats i bucle principal
|       +-- transport.go     # Interfície Transport i LocalTransport (canals en memòria)
|       +-- types.go         # Tipus de missatge (Message, MsgType) i estats (State)
|
+-- go.mod
+-- LICENSE
+-- README.md
```

| Fitxer | Responsabilitat |
|---|---|
| `internal/raft/types.go` | Defineix `Message` (equivalent a un paquet RPC) i les constants `MsgRequestVote`, `MsgRequestVoteResp`, `MsgAppendEntries`, `MsgAppendEntriesResp` i els tres estats |
| `internal/raft/transport.go` | Un canal amb buffer de 64 missatges per node; `Send` hi deixa el missatge i `Recv` el retorna |
| `internal/raft/node.go` | Struct `Node`, gestors de `RequestVote` i `AppendEntries` i els bucles `runFollower`, `runCandidate` i `runLeader` |
| `cmd/raft-demo/main.go` | Crea els nodes, els connecta al transport i controla el seu cicle de vida amb un `context` |

## El protocol

### Estats

1. **Follower.** Estat passiu: només respon. Si passa el termini d'elecció sense rebre cap missatge, passa a *candidate*.
2. **Candidate.** Incrementa el *term*, vota per si mateix i envia `RequestVote` a tots els altres. Surt de l'estat quan guanya, quan veu un líder legítim o un *term* superior, o quan expira el termini i recomença l'elecció.
3. **Leader.** Envia *heartbeats* de forma periòdica. Si veu un *term* superior, torna a ser *follower*.

### Elecció de líder

1. **Termini.** Quan expira el termini d'un *follower*, incrementa el seu *term* i passa a *candidate*.
2. **Autovot.** El candidat vota per si mateix.
3. **Difusió.** Envia `MsgRequestVote` a tots els altres nodes.
4. **Recompte.** Amb una majoria de vots (`N/2 + 1`) passa a *leader*. Si rep un `AppendEntries` amb *term* igual o superior, accepta l'altre líder i torna a *follower*. Si el termini acaba sense guanyador, incrementa el *term* i comença una elecció nova.

### Heartbeats

Un cop elegit, `runLeader` envia un *heartbeat* immediat i després un cada 100 ms amb un `time.Ticker`. Com que el termini dels *followers* és de 300 a 600 ms, mentre el líder estigui viu no apareixen candidats nous.

## Detalls tècnics

### Model de concurrència

- **Una goroutine per node.** Cada `Node.Run` fa de servidor independent.
- **L'estat no es comparteix.** Els camps `term` i `votedFor` només els toca la goroutine del seu node, de manera que no cal protegir-los amb un mutex. El `sync.Mutex` del codi (`printMu`) només serveix perquè els logs de diferents nodes no es barregin.
- **Canals.** Els nodes es comuniquen només a través del transport. Cada estat espera en un `select` que combina el canal del node, el termini i `ctx.Done()`.
- **Aturada ordenada.** `cmd/raft-demo/main.go` cancel·la un `context` compartit i espera tots els nodes amb un `sync.WaitGroup`.

### Reinici del termini

`runFollower` crea un `time.After` nou a cada volta del bucle. Per tant, el termini es reinicia cada vegada que arriba qualsevol missatge, no només un *heartbeat* vàlid.

### Transport en memòria

```go
type Transport interface {
    Send(m Message)
    Recv(id int) <-chan Message
}
```

`LocalTransport` guarda un `map[int]chan Message`. No simula pèrdues ni retards de paquets. Gràcies a la interfície, es podria substituir per HTTP o gRPC sense modificar `internal/raft/node.go`.

## Instal·lació i execució

```bash
git clone https://github.com/H4zz0/go-raft-consensus.git
cd go-raft-consensus
go run ./cmd/raft-demo
```

Per compilar-lo a un executable: `go build -o raft-node ./cmd/raft-demo`.

### Sortida

Una execució típica (s'ha comprovat amb `go run -race ./cmd/raft-demo`, sense avisos de condicions de carrera):

```
[n1 t=0] starting as Follower
[n1 t=0] election timeout, switching to Candidate
[n2 t=1] voted for 1 at term 1
[n0 t=1] voted for 1 at term 1
[n1 t=1] Majority achieved (2 votes), becoming Leader
[n1 t=1] → Leader (term 1)
```

L'identificador del líder i els temps canvien entre execucions, perquè els terminis són aleatoris. Un cop elegit, el líder es manté fins que s'atura el clúster als 10 segons.

## Configuració

La configuració està en constants del codi:

| Paràmetre | On | Valor |
|---|---|---|
| Nombre de nodes | `cmd/raft-demo/main.go` (`numNodes`) | 3 |
| Durada de la simulació | `cmd/raft-demo/main.go` (`time.Sleep`) | 10 s |
| Termini d'elecció | `internal/raft/node.go` (`randomElectionTimeout`) | 300–600 ms |
| Interval de *heartbeat* | `internal/raft/node.go` (`runLeader`) | 100 ms |
| Mida del buffer per node | `internal/raft/transport.go` | 64 missatges |

## Limitacions conegudes

- **No hi ha registre ni replicació.** Els missatges `AppendEntries` són només *heartbeats*.
- **No hi ha persistència.** `term` i `votedFor` viuen només en memòria.
- **Transport ideal.** No hi ha pèrdua, retard ni particions de xarxa. Si el buffer d'un node s'omplís, `Send` es bloquejaria.
- **No hi ha tests unitaris.** La comprovació és manual, observant els logs.

## Roadmap

- [ ] Replicació del registre (`Log` al `Node`)
- [ ] Persistència de `term`, `votedFor` i el registre
- [ ] Transport real amb `net/rpc` o gRPC
- [ ] Simulació de pèrdua i retard de missatges al transport en memòria
- [ ] Canvis de membres del clúster
- [ ] Tests unitaris per a les transicions d'estat

## Autor i llicència

| Desenvolupador | Contacte |
|---|---|
| Hamza El Haddad Sabri | [github.com/H4zz0](https://github.com/H4zz0) |

Llicència MIT. Consulta el fitxer `LICENSE`.
