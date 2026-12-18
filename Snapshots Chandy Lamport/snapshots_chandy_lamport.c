/*
 * Etapa 4 - Snapshot de Chandy/Lamport sobre a Etapa 3 (MPI + pthreads)
 *
 * Mesma arquitetura da Etapa 3:
 *
 *   MPI -> [Thread Receptora] -> fila_recepcao -> [Thread Central] -> fila_envio -> [Thread Emissora] -> MPI
 *
 *  - Thread Receptora: MPI_Recv de qualquer origem. Relógios comuns vão para a fila de recepção;
 *    marcadores são tratados aqui mesmo (algoritmo de snapshot do participante).
 *  - Thread Central: executa o fluxo EVENT / SEND / RECEIVE (RECEIVE não fixo) e, no processo
 *    INICIADOR, a operação SNAPSHOT.
 *  - Thread Emissora: retira da fila de envio e faz MPI_Send (relógios e marcadores, em ordem FIFO).
 *
 * Marcador: relógio especial com estado (-1, -1, -1).
 *
 * INICIADOR (P0 por padrão, chamando SNAPSHOT logo após o SEND(1), como no esquema):
 *   1. A thread central chama SNAPSHOT.
 *   2. Salva o estado corrente do relógio local.
 *   3. Coloca um marcador para cada um dos demais processos na fila de envio.
 *   4. Para cada canal de entrada, salva os relógios recebidos até chegar o marcador daquele canal.
 *      Os relógios que já estavam na fila de recepção (recebidos, mas ainda não processados pela
 *      thread central) também entram no estado do canal, pois não fazem parte do estado salvo.
 *      Ao receber marcador de todos os canais, imprime o snapshot local.
 *
 * PARTICIPANTE:
 *   1. Começa ao receber o primeiro marcador.
 *   2. Espera a fila de recepção esvaziar (todos os relógios anteriores ao marcador consumidos e
 *      processados pela thread central) e só então salva o estado corrente do relógio local.
 *   3. Coloca marcadores para os demais processos na fila de envio (FIFO).
 *   4. Para cada canal por onde ainda não chegou marcador, salva os relógios recebidos até chegar
 *      o marcador daquele canal. Ao receber marcador de todos os canais, imprime o snapshot local.
 *
 * O snapshot roda em paralelo com o fluxo de mensagens e não altera nenhum relógio.
 *
 * Compilação: mpicc -g -Wall -o snapshot snapshots_chandy_lamport.c -lpthread
 * Execução:   mpiexec -n 3 --oversubscribe ./snapshot
 *
 * Para mudar o iniciador, o momento do snapshot ou as pausas, sem editar o código:
 *   mpicc -g -Wall -DSNAP_INICIADOR=1 -DSNAP_APOS_PASSOS=1 -DATRASO_S=0 -o snapshot snapshots_chandy_lamport.c -lpthread
 */

#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <pthread.h>
#include <unistd.h>

#define NP          3   /* número de processos */
#define TAM_FILA    5   /* capacidade de cada fila (produtor/consumidor) */
#define MAX_CANAL   8   /* máximo de relógios gravados no estado de cada canal */
#define TAG_RELOGIO 0
#define TAG_FIM     1   /* usada só para encerrar a thread receptora */

#ifndef ATRASO_S
#define ATRASO_S 1          /* pausa entre as operações da thread central (segundos) */
#endif
#ifndef SNAP_INICIADOR
#define SNAP_INICIADOR 0    /* rank que chama SNAPSHOT */
#endif
#ifndef SNAP_APOS_PASSOS
#define SNAP_APOS_PASSOS 2  /* nº de operações executadas antes do SNAPSHOT (2 = depois do SEND(1) de P0) */
#endif

/* ------------------------------------------------------------------ */
/* Relógio vetorial                                                    */
/* ------------------------------------------------------------------ */

typedef struct {
    int p[NP];      /* relógio vetorial; (-1,-1,-1) = marcador */
    int origem;
    int destino;    /* usado na fila de envio; -1 = encerrar a thread emissora */
} Clock;

static int eh_marcador(const int *p) { return p[0] == -1 && p[1] == -1 && p[2] == -1; }

static int my_rank, comm_sz;

static int relogio[NP];                 /* relógio do processo (escrito só pela thread central) */
static pthread_mutex_t mutex_relogio = PTHREAD_MUTEX_INITIALIZER;

static void logp(const char *thr, const char *fmt, ...) {
    char corpo[256];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(corpo, sizeof corpo, fmt, ap);
    va_end(ap);
    printf("[P%d][%-8s] %s\n", my_rank, thr, corpo);
    fflush(stdout);
}

/* ------------------------------------------------------------------ */
/* Fila Produtor/Consumidor (buffer circular)                          */
/* ------------------------------------------------------------------ */

typedef struct {
    const char *nome;
    Clock buf[TAM_FILA];
    int ini, fim, count;
    int nao_processados;            /* colocados na fila e ainda não processados pelo consumidor */
    pthread_mutex_t mutex;
    pthread_cond_t condFull;        /* produtor espera aqui quando a fila está cheia */
    pthread_cond_t condEmpty;       /* consumidor espera aqui quando a fila está vazia */
    pthread_cond_t condProcessado;  /* sinalizada quando o consumidor termina de processar um item */
} Fila;

static Fila fila_recepcao;  /* Thread Receptora -> Thread Central  */
static Fila fila_envio;     /* Thread Central / Receptora -> Thread Emissora */

static void fila_init(Fila *f, const char *nome) {
    memset(f, 0, sizeof *f);
    f->nome = nome;
    pthread_mutex_init(&f->mutex, NULL);
    pthread_cond_init(&f->condFull, NULL);
    pthread_cond_init(&f->condEmpty, NULL);
    pthread_cond_init(&f->condProcessado, NULL);
}

static void fila_destroy(Fila *f) {
    pthread_mutex_destroy(&f->mutex);
    pthread_cond_destroy(&f->condFull);
    pthread_cond_destroy(&f->condEmpty);
    pthread_cond_destroy(&f->condProcessado);
}

/* Chamar com o mutex travado: espera haver espaço e insere */
static void fila_inserir_travada(Fila *f, Clock c) {
    while (f->count == TAM_FILA) {
        logp("FILA", "%s CHEIA! Produtor bloqueado.", f->nome);
        pthread_cond_wait(&f->condFull, &f->mutex);
    }
    f->buf[f->fim] = c;
    f->fim = (f->fim + 1) % TAM_FILA;
    f->count++;
    f->nao_processados++;
    pthread_cond_signal(&f->condEmpty);
}

static void submitClock(Fila *f, Clock c) {
    pthread_mutex_lock(&f->mutex);
    fila_inserir_travada(f, c);
    pthread_mutex_unlock(&f->mutex);
}

static Clock getClock(Fila *f) {
    pthread_mutex_lock(&f->mutex);
    while (f->count == 0) {
        logp("FILA", "%s VAZIA! Consumidor bloqueado.", f->nome);
        pthread_cond_wait(&f->condEmpty, &f->mutex);
    }
    Clock c = f->buf[f->ini];
    f->ini = (f->ini + 1) % TAM_FILA;
    f->count--;
    pthread_cond_signal(&f->condFull);
    pthread_mutex_unlock(&f->mutex);
    return c;
}

/* O consumidor avisa que terminou de processar o item retirado */
static void fila_processado(Fila *f) {
    pthread_mutex_lock(&f->mutex);
    f->nao_processados--;
    pthread_cond_broadcast(&f->condProcessado);
    pthread_mutex_unlock(&f->mutex);
}

/* Espera todo item já colocado na fila ser consumido e processado */
static void fila_esperar_esvaziar(Fila *f) {
    pthread_mutex_lock(&f->mutex);
    if (f->nao_processados > 0)
        logp("SNAPSHOT", "Aguardando a fila de recepcao esvaziar (%d relogio(s) pendente(s))",
             f->nao_processados);
    while (f->nao_processados > 0)
        pthread_cond_wait(&f->condProcessado, &f->mutex);
    pthread_mutex_unlock(&f->mutex);
}

/* ------------------------------------------------------------------ */
/* Estado do snapshot                                                  */
/* ------------------------------------------------------------------ */

/* Só ints: vai inteiro pelo MPI_Gather no final */
typedef struct {
    int relogio[NP];                 /* estado salvo do processo */
    int n_canal[NP];                 /* n_canal[k]: nº de relógios no canal Pk -> este processo */
    int canal[NP][MAX_CANAL][NP];    /* relógios gravados em cada canal de entrada */
} SnapLocal;

static SnapLocal snap;
static int snap_gravou = 0;          /* estado local já salvo? */
static int snap_marcador[NP];        /* marcador do canal k já chegou? */
static int snap_concluido = 0;
static pthread_mutex_t mutex_snap = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t cond_snap_concluido = PTHREAD_COND_INITIALIZER;

/* Chamar com mutex_snap travado */
static void canal_registrar(int k, const int *p) {
    if (snap.n_canal[k] >= MAX_CANAL) {
        fprintf(stderr, "[P%d] estado do canal excedeu MAX_CANAL\n", my_rank);
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
    memcpy(snap.canal[k][snap.n_canal[k]++], p, NP * sizeof(int));
}

static void enviar_marcadores(void) {
    for (int d = 0; d < NP; d++) {
        if (d == my_rank) continue;
        Clock mk = {{-1, -1, -1}, my_rank, d};
        submitClock(&fila_envio, mk);
        logp("SNAPSHOT", "Marcador (-1,-1,-1) colocado na fila de envio -> P%d", d);
    }
}

static void imprimir_snapshot_local(void) {
    logp("SNAPSHOT", "======== SNAPSHOT LOCAL CONCLUIDO ========");
    logp("SNAPSHOT", "Estado salvo do relogio: (%d, %d, %d)", snap.relogio[0], snap.relogio[1], snap.relogio[2]);
    for (int k = 0; k < NP; k++) {
        if (k == my_rank) continue;
        char linha[200];
        int pos = snprintf(linha, sizeof linha, "Estado do canal P%d->P%d = {", k, my_rank);
        for (int i = 0; i < snap.n_canal[k]; i++)
            pos += snprintf(linha + pos, sizeof linha - pos, "%s(%d,%d,%d)", i ? ", " : "",
                            snap.canal[k][i][0], snap.canal[k][i][1], snap.canal[k][i][2]);
        snprintf(linha + pos, sizeof linha - pos, "}");
        logp("SNAPSHOT", "%s", linha);
    }
}

/* Chamar com mutex_snap travado */
static void verificar_conclusao(void) {
    for (int k = 0; k < NP; k++)
        if (k != my_rank && !snap_marcador[k]) return;
    snap_concluido = 1;
    imprimir_snapshot_local();
    pthread_cond_broadcast(&cond_snap_concluido);
}

/* INICIADOR: chamado pela thread central */
static void Snapshot(void) {
    logp("SNAPSHOT", "*** SNAPSHOT() chamado: P%d e o iniciador ***", my_rank);

    /* Trava a fila e o snapshot juntos: nenhum relógio entra na fila no meio da gravação */
    pthread_mutex_lock(&fila_recepcao.mutex);
    pthread_mutex_lock(&mutex_snap);

    /* PASSO 2: salva o estado corrente do relógio local */
    pthread_mutex_lock(&mutex_relogio);
    memcpy(snap.relogio, relogio, sizeof relogio);
    pthread_mutex_unlock(&mutex_relogio);
    snap_gravou = 1;
    logp("SNAPSHOT", "Estado do relogio salvo: (%d, %d, %d)", snap.relogio[0], snap.relogio[1], snap.relogio[2]);

    /* Relógios já recebidos mas ainda não processados pertencem ao estado do canal */
    for (int i = 0, idx = fila_recepcao.ini; i < fila_recepcao.count; i++, idx = (idx + 1) % TAM_FILA) {
        Clock *c = &fila_recepcao.buf[idx];
        canal_registrar(c->origem, c->p);
        logp("SNAPSHOT", "Relogio (%d,%d,%d) ainda na fila de recepcao -> estado do canal P%d->P%d",
             c->p[0], c->p[1], c->p[2], c->origem, my_rank);
    }

    pthread_mutex_unlock(&mutex_snap);
    pthread_mutex_unlock(&fila_recepcao.mutex);

    /* PASSO 3: marcadores para todos os demais processos */
    enviar_marcadores();
}

/* PARTICIPANTE (e iniciador, para os marcadores que voltam): chamado pela thread receptora */
static void tratar_marcador(int origem) {
    logp("SNAPSHOT", "Marcador recebido de P%d", origem);

    pthread_mutex_lock(&mutex_snap);
    int primeiro = !snap_gravou;
    pthread_mutex_unlock(&mutex_snap);

    if (primeiro) {
        /* PASSO 1/2: primeiro marcador. Só a thread receptora coloca relógios na fila de recepção,
           e ela está aqui; então, quando a fila esvaziar, nada mais entra até o estado ser salvo. */
        logp("SNAPSHOT", "Primeiro marcador: participante inicia o snapshot");
        fila_esperar_esvaziar(&fila_recepcao);

        pthread_mutex_lock(&mutex_snap);
        pthread_mutex_lock(&mutex_relogio);
        memcpy(snap.relogio, relogio, sizeof relogio);
        pthread_mutex_unlock(&mutex_relogio);
        snap_gravou = 1;
        pthread_mutex_unlock(&mutex_snap);
        logp("SNAPSHOT", "Estado do relogio salvo: (%d, %d, %d)", snap.relogio[0], snap.relogio[1], snap.relogio[2]);

        /* PASSO 3 */
        enviar_marcadores();
    }

    /* PASSO 4: o canal origem->este processo para de ser gravado */
    pthread_mutex_lock(&mutex_snap);
    snap_marcador[origem] = 1;
    verificar_conclusao();
    pthread_mutex_unlock(&mutex_snap);
}

/* ------------------------------------------------------------------ */
/* Operações do relógio vetorial (Thread Central)                      */
/* ------------------------------------------------------------------ */

static void imprime(const char *acao) {
    logp("CENTRAL", "%-24s -> (%d, %d, %d)", acao, relogio[0], relogio[1], relogio[2]);
}

static void Event(void) {
    pthread_mutex_lock(&mutex_relogio);
    relogio[my_rank]++;
    pthread_mutex_unlock(&mutex_relogio);
    imprime("EVENT");
}

static void Send(int destino) {
    pthread_mutex_lock(&mutex_relogio);
    relogio[my_rank]++;
    Clock c;
    memcpy(c.p, relogio, sizeof relogio);
    pthread_mutex_unlock(&mutex_relogio);
    c.origem = my_rank;
    c.destino = destino;
    submitClock(&fila_envio, c);         /* a Thread Emissora faz o MPI_Send */

    char acao[32];
    snprintf(acao, sizeof acao, "SEND -> P%d", destino);
    imprime(acao);
}

static void Receive(void) {
    Clock c = getClock(&fila_recepcao);  /* qualquer relógio da fila: RECEIVE não é fixo */
    pthread_mutex_lock(&mutex_relogio);
    relogio[my_rank]++;
    for (int i = 0; i < NP; i++)
        if (c.p[i] > relogio[i]) relogio[i] = c.p[i];
    pthread_mutex_unlock(&mutex_relogio);
    fila_processado(&fila_recepcao);

    char acao[40];
    snprintf(acao, sizeof acao, "RECEIVE <- P%d (%d,%d,%d)", c.origem, c.p[0], c.p[1], c.p[2]);
    imprime(acao);
}

/* ------------------------------------------------------------------ */
/* Fluxo de operações (diagrama)                                       */
/* ------------------------------------------------------------------ */

enum { EVENT, SEND, RECEIVE };
typedef struct { int op; int destino; } Op;

static const Op fluxo_p0[] = {{EVENT, 0}, {SEND, 1}, {RECEIVE, 0}, {SEND, 2}, {RECEIVE, 0}, {SEND, 1}, {EVENT, 0}};
static const Op fluxo_p1[] = {{SEND, 0}, {RECEIVE, 0}, {RECEIVE, 0}};
static const Op fluxo_p2[] = {{EVENT, 0}, {SEND, 0}, {RECEIVE, 0}};

static const Op *fluxos[NP] = {fluxo_p0, fluxo_p1, fluxo_p2};
static const int n_ops[NP] = {
    (int)(sizeof fluxo_p0 / sizeof fluxo_p0[0]),
    (int)(sizeof fluxo_p1 / sizeof fluxo_p1[0]),
    (int)(sizeof fluxo_p2 / sizeof fluxo_p2[0])
};

/* ------------------------------------------------------------------ */
/* Threads                                                             */
/* ------------------------------------------------------------------ */

static void *threadCentral(void *arg) {
    (void)arg;
    const Op *f = fluxos[my_rank];
    int iniciador = (my_rank == SNAP_INICIADOR);

    for (int i = 0; i < n_ops[my_rank]; i++) {
        if (iniciador && i == SNAP_APOS_PASSOS) Snapshot();
        switch (f[i].op) {
            case EVENT:   Event();             break;
            case SEND:    Send(f[i].destino);  break;
            case RECEIVE: Receive();           break;
        }
        if (i + 1 < n_ops[my_rank]) sleep(ATRASO_S);
    }
    if (iniciador && !snap_gravou) Snapshot();   /* fluxo menor que SNAP_APOS_PASSOS */

    /* O fluxo acabou, mas o snapshot pode ainda estar em andamento */
    pthread_mutex_lock(&mutex_snap);
    while (!snap_concluido)
        pthread_cond_wait(&cond_snap_concluido, &mutex_snap);
    pthread_mutex_unlock(&mutex_snap);
    return NULL;
}

static void *threadReceptora(void *arg) {
    (void)arg;
    while (1) {
        int buf[NP];
        MPI_Status st;
        MPI_Recv(buf, NP, MPI_INT, MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &st);
        if (st.MPI_TAG == TAG_FIM) break;

        if (eh_marcador(buf)) {
            tratar_marcador(st.MPI_SOURCE);
            continue;
        }

        Clock c;
        memcpy(c.p, buf, sizeof buf);
        c.origem = st.MPI_SOURCE;
        c.destino = my_rank;
        logp("RECEPTOR", "recebeu de P%d (%d, %d, %d) -> fila de recepcao", c.origem, c.p[0], c.p[1], c.p[2]);

        /* Grava no estado do canal (se for o caso) e insere na fila de forma atômica */
        pthread_mutex_lock(&fila_recepcao.mutex);
        pthread_mutex_lock(&mutex_snap);
        if (snap_gravou && !snap_marcador[c.origem]) {
            canal_registrar(c.origem, c.p);
            logp("SNAPSHOT", "Relogio (%d,%d,%d) gravado no estado do canal P%d->P%d",
                 c.p[0], c.p[1], c.p[2], c.origem, my_rank);
        }
        pthread_mutex_unlock(&mutex_snap);
        fila_inserir_travada(&fila_recepcao, c);
        pthread_mutex_unlock(&fila_recepcao.mutex);
    }
    return NULL;
}

static void *threadEmissora(void *arg) {
    (void)arg;
    while (1) {
        Clock c = getClock(&fila_envio);
        if (c.destino < 0) break;        /* sentinela de encerramento */
        MPI_Send(c.p, NP, MPI_INT, c.destino, TAG_RELOGIO, MPI_COMM_WORLD);
        if (eh_marcador(c.p))
            logp("EMISSOR", "enviou MARCADOR para P%d", c.destino);
        else
            logp("EMISSOR", "enviou para P%d (%d, %d, %d)", c.destino, c.p[0], c.p[1], c.p[2]);
    }
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Snapshot global (consolidado no rank 0)                             */
/* ------------------------------------------------------------------ */

static void imprimir_snapshot_global(const SnapLocal *todos) {
    printf("\n================ SNAPSHOT GLOBAL (Chandy/Lamport) ================\n");
    for (int i = 0; i < NP; i++)
        printf("Estado de P%d: (%d, %d, %d)\n", i, todos[i].relogio[0], todos[i].relogio[1], todos[i].relogio[2]);
    printf("\n");
    int em_transito = 0;
    for (int i = 0; i < NP; i++) {
        for (int j = 0; j < NP; j++) {
            if (i == j) continue;
            const SnapLocal *dst = &todos[j];   /* canal Pi->Pj é gravado por Pj */
            printf("Canal P%d->P%d = {", i, j);
            for (int m = 0; m < dst->n_canal[i]; m++) {
                printf("%s(%d,%d,%d)", m ? ", " : "", dst->canal[i][m][0], dst->canal[i][m][1], dst->canal[i][m][2]);
                em_transito++;
            }
            printf("}\n");
        }
    }
    /* Corte consistente: nenhum processo conhece mais eventos de Pi do que Pi tinha no seu estado */
    int consistente = 1;
    for (int i = 0; i < NP; i++)
        for (int j = 0; j < NP; j++)
            if (todos[j].relogio[i] > todos[i].relogio[i]) consistente = 0;
    printf("\nRelogios em transito no corte: %d\n", em_transito);
    printf("Corte consistente (verificado pelos relogios vetoriais): %s\n", consistente ? "SIM" : "NAO");
    printf("===================================================================\n\n");
    fflush(stdout);
}

/* ------------------------------------------------------------------ */
/* main                                                                */
/* ------------------------------------------------------------------ */

int main(int argc, char *argv[]) {
    int provided;
    MPI_Init_thread(&argc, &argv, MPI_THREAD_MULTIPLE, &provided);
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_sz);

    if (provided < MPI_THREAD_MULTIPLE) {
        fprintf(stderr, "MPI sem suporte a MPI_THREAD_MULTIPLE\n");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
    if (comm_sz != NP) {
        if (my_rank == 0) fprintf(stderr, "Execute com 3 processos: mpiexec -n 3 ./snapshot\n");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    fila_init(&fila_recepcao, "Fila de recepcao");
    fila_init(&fila_envio, "Fila de envio");

    if (my_rank == 0)
        printf("\n--- ETAPA 4: SNAPSHOT DE CHANDY/LAMPORT (iniciador: P%d, apos %d operacoes) ---\n\n",
               SNAP_INICIADOR, SNAP_APOS_PASSOS);
    MPI_Barrier(MPI_COMM_WORLD);

    pthread_t t_receptora, t_central, t_emissora;
    pthread_create(&t_receptora, NULL, threadReceptora, NULL);
    pthread_create(&t_emissora, NULL, threadEmissora, NULL);
    pthread_create(&t_central, NULL, threadCentral, NULL);

    /* 1) Fluxo terminado e snapshot local concluído */
    pthread_join(t_central, NULL);

    /* 2) Encerra a emissora depois que ela esvaziar a fila de envio */
    Clock fim = {{0, 0, 0}, my_rank, -1};
    submitClock(&fila_envio, fim);
    pthread_join(t_emissora, NULL);

    /* 3) Encerra a receptora: todos os relógios e marcadores destinados a este processo já chegaram */
    int vazio[NP] = {0, 0, 0};
    MPI_Send(vazio, NP, MPI_INT, my_rank, TAG_FIM, MPI_COMM_WORLD);
    pthread_join(t_receptora, NULL);

    /* Consolida o snapshot no rank 0 */
    SnapLocal todos[NP];
    MPI_Gather(&snap, (int)sizeof(SnapLocal), MPI_BYTE, todos, (int)sizeof(SnapLocal), MPI_BYTE, 0, MPI_COMM_WORLD);
    if (my_rank == 0) imprimir_snapshot_global(todos);

    MPI_Barrier(MPI_COMM_WORLD);
    printf("[P%d] Relogio final: (%d, %d, %d)\n", my_rank, relogio[0], relogio[1], relogio[2]);
    fflush(stdout);

    fila_destroy(&fila_recepcao);
    fila_destroy(&fila_envio);
    MPI_Finalize();
    return 0;
}
