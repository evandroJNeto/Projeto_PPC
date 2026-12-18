# Projeto PPC

Alunos: Evandro José dos Santos Neto, Kelvin Fagundes Gomes de Souza e Mizael Paris Leite

Trabalho da disciplina de Programação Paralela e Concorrente, dividido em 4 etapas.

| Etapa | Conteúdo | Arquivo |
|---|---|---|
| 1 | Relógios vetoriais com MPI | `RelogiosVetoriais/main.c` |
| 2 | Produtor/Consumidor com pthreads | `ProdutorConsumidor/prod_cons.c` |
| 3 | Relógios vetoriais + Produtor/Consumidor | `ProdutorConsumidor/prod_cons_mpi.c` |
| 4 | Snapshot de Chandy/Lamport | `Snapshots Chandy Lamport/snapshots_chandy_lamport.c` |

Todas as etapas com MPI usam 3 processos e seguem o mesmo diagrama de fluxo de mensagens:

- P0: EVENT, SEND(1), RECEIVE, SEND(2), RECEIVE, SEND(1), EVENT
- P1: SEND(0), RECEIVE, RECEIVE
- P2: EVENT, SEND(0), RECEIVE

## Etapa 1: Relógios Vetoriais (main.c)

Cada processo MPI mantém um relógio vetorial e o atualiza em eventos internos, envios e recebimentos.

```
mpicc -o main main.c
mpiexec -n 3 --oversubscribe ./main
```

## Etapa 2: Produtor-Consumidor (prod_cons.c)

Produtores e consumidores (3 de cada) trocam relógios vetoriais por uma fila de tamanho 5, sincronizada com mutex e variáveis de condição. Mude `CENARIO` no código para escolher:

1. fila cheia (produtores bloqueiam)
2. fila vazia (consumidores bloqueiam)

```
gcc -g -Wall -o prod_cons prod_cons.c -lpthread
./prod_cons
```

O programa roda em loop infinito; encerre com Ctrl+C.

## Etapa 3: Relógios Vetoriais + Produtor/Consumidor (prod_cons_mpi.c)

Integra as Etapas 1 e 2. Cada processo MPI possui três threads ligadas por duas filas:

```
MPI -> [Thread Receptora] -> fila de recepção -> [Thread Central] -> fila de envio -> [Thread Emissora] -> MPI
```

- **Thread Receptora:** recebe qualquer relógio enviado ao processo (`MPI_Recv` com `MPI_ANY_SOURCE`) e o coloca na fila de recepção. É produtora da fila de recepção.
- **Thread Central:** executa o fluxo de operações (EVENT, SEND e RECEIVE). O SEND coloca o relógio na fila de envio; o RECEIVE retira qualquer relógio da fila de recepção (o RECEIVE não é fixo). É consumidora da fila de recepção e produtora da fila de envio.
- **Thread Emissora:** retira cada relógio da fila de envio e o envia ao destinatário via `MPI_Send`. É consumidora da fila de envio.

Cada fila é controlada de forma independente, com um mutex e duas variáveis de condição (cheia e vazia).

```
mpicc -g -Wall -o prod_cons_mpi prod_cons_mpi.c -lpthread
mpiexec -n 3 --oversubscribe ./prod_cons_mpi
```

Como o RECEIVE não é fixo, o estado de alguns relógios pode variar entre execuções (por exemplo, o primeiro RECEIVE de P0 pode obter o relógio de P2 antes do de P1). Para deixar isso mais visível, compile sem as pausas entre as operações:

```
mpicc -g -Wall -DATRASO_S=0 -o prod_cons_mpi prod_cons_mpi.c -lpthread
```

## Etapa 4: Snapshots de Chandy/Lamport (snapshots_chandy_lamport.c)

Implementação do algoritmo de snapshot de Chandy/Lamport em cima da Etapa 3: mesmas três threads (receptora, central e emissora), mesmas duas filas e RECEIVE não fixo. O marcador é um relógio especial com estado (-1, -1, -1).

- **Thread Receptora:** faz o `MPI_Recv` de qualquer origem. Relógios comuns vão para a fila de recepção; marcadores são tratados por ela (algoritmo do participante).
- **Thread Central:** executa o fluxo EVENT, SEND e RECEIVE e, no processo iniciador, a operação SNAPSHOT.
- **Thread Emissora:** envia via MPI os relógios e os marcadores da fila de envio, em ordem FIFO.

**Iniciador (P0, chamando SNAPSHOT logo após o SEND(1)):**
1. A thread central chama SNAPSHOT.
2. Salva o estado corrente do relógio local.
3. Coloca um marcador para cada um dos demais processos na fila de envio.
4. Grava, por canal de entrada, os relógios recebidos até chegar o marcador daquele canal. Relógios que já estavam na fila de recepção (recebidos, mas ainda não processados) também entram no estado do canal.

**Participante:**
1. Começa ao receber o primeiro marcador.
2. Espera a fila de recepção esvaziar (todos os relógios anteriores ao marcador consumidos e processados pela thread central) e só então salva o estado do relógio local.
3. Coloca marcadores para os demais processos na fila de envio.
4. Grava, para cada canal por onde ainda não chegou marcador, os relógios recebidos até chegar o marcador daquele canal.

Quando um processo recebe marcador de todos os canais de entrada, imprime seu snapshot local (estado salvo e estado de cada canal). O snapshot roda em paralelo com o fluxo de mensagens e não altera nenhum relógio. Ao final, o rank 0 consolida e imprime o snapshot global e verifica, pelos relógios vetoriais, se o corte é consistente.

```
mpicc -g -Wall -o snapshot snapshots_chandy_lamport.c -lpthread
mpiexec -n 3 --oversubscribe ./snapshot
```

Para mudar o iniciador, o momento do snapshot (nº de operações antes do SNAPSHOT) ou remover as pausas sem editar o código:

```
mpicc -g -Wall -DSNAP_INICIADOR=1 -DSNAP_APOS_PASSOS=1 -DATRASO_S=0 -o snapshot snapshots_chandy_lamport.c -lpthread
```
