/*
 * Etapa 4 - Snapshots de Chandy/Lamport sobre relógios vetoriais (MPI + pthreads)
 *
 * Arquitetura de cada processo MPI (modelo de referência da Etapa 4):
 *
 *   MPI -> [Thread Entrada] -> fila_entrada -> [Thread Relógios Vetoriais] -> fila_saida -> [Thread Saída] -> MPI
 *
 *  - Thread de Entrada: só faz MPI_Recv (MPI_ANY_SOURCE) e coloca na fila_entrada.
 *  - Thread de Relógios Vetoriais: dona do relógio. Executa o roteiro do processo
 *    (eventos, envios, recebimentos), trata os marcadores e grava o snapshot.
 *  - Thread de Saída: retira da fila_saida e faz MPI_Send.
 *  - As filas intermediárias seguem o modelo Produtor/Consumidor (mutex + 2 variáveis de condição).
 *
 * Algoritmo de Chandy/Lamport (canais FIFO):
 *  1. O iniciador grava seu estado local (relógio) e envia um MARCADOR por todos os canais de saída.
 *  2. Ao receber o 1º marcador, o processo grava seu estado, envia marcadores por todos
 *     os canais de saída e passa a gravar as mensagens que chegam em cada canal de entrada
 *     até receber o marcador daquele canal.
 *  3. O snapshot local termina quando chegou um marcador de cada canal de entrada.
 *
 * FIFO: todas as mensagens (aplicação e marcadores) de um processo passam por UMA fila de
 * saída e UMA thread de saída, e o MPI não ultrapassa mensagens com mesma origem/destino/tag.
 *
 * Observação sobre o estado do canal: uma mensagem que já saiu da fila_entrada mas ainda não
 * foi consumida pelo roteiro (está em "pend") ainda NÃO faz parte do estado do processo, então
 * ela pertence ao estado do canal. Por isso, ao gravar o estado local, o conteúdo de "pend[k]"
 * é copiado para o estado do canal k.
 *
 * Compilação: mpicc -g -Wall -o snapshot snapshot_chandy_lamport.c -lpthread
 * Execução:   mpiexec -n 3 --oversubscribe ./snapshot
 *
 * Para mudar quem inicia e quando, sem editar o código:
 *   mpicc -g -Wall -DSNAP_INICIADOR=1 -DSNAP_APOS_PASSOS=1 -o snapshot snapshot_chandy_lamport.c -lpthread
 */

#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <pthread.h>
#include <unistd.h>

#define NP 3                 /* número de processos (fixo, como nas etapas anteriores) */
#define TAG 0
#define TAM_FILA 8           /* capacidade das filas Produtor/Consumidor */
#define MAX_PEND 8           /* mensagens de aplicação aguardando o roteiro, por origem */
#define MAX_CANAL 8          /* mensagens gravadas no estado de cada canal */
#define ATRASO_S 1           /* pausa entre os passos do roteiro (segundos) */

/* ---- Configuração do snapshot ---- */
#ifndef SNAP_INICIADOR
#define SNAP_INICIADOR 0     /* rank que inicia o snapshot (pode usar -DSNAP_INICIADOR=1) */
#endif
#ifndef SNAP_APOS_PASSOS
#define SNAP_APOS_PASSOS 2   /* nº de passos do roteiro executados antes de iniciar */
#endif
#define SNAP_ID 1

#define FMT_CLK "(%d,%d,%d)"
#define CLK(v) (v)[0], (v)[1], (v)[2]

enum { MSG_APP = 0, MSG_MARCADOR = 1, MSG_FIM = 2 };

/* Mensagem trocada entre processos e entre threads (só ints: vai inteira pelo MPI) */
typedef struct {
    int tipo;
    int origem;
    int destino;
    int rotulo;              /* rótulo do evento de envio (a, b, ...) */
    int snap_id;             /* id do snapshot (marcadores) */
    int relogio[NP];         /* relógio vetorial do remetente */
} Mensagem;

#define N_INTS_MSG ((int)(sizeof(Mensagem) / sizeof(int)))

/* ------------------------------------------------------------------ */
/* Variáveis globais                                                   */
/* ------------------------------------------------------------------ */

static int my_rank, comm_sz;

/* ------------------------------------------------------------------ */
/* Fila Produtor/Consumidor (buffer circular)                          */
/* ------------------------------------------------------------------ */

typedef struct {
    Mensagem buf[TAM_FILA];
    int ini, fim, n;
    pthread_mutex_t mutex;
    pthread_cond_t cond_cheia;   /* produtor espera aqui quando a fila está cheia */
    pthread_cond_t cond_vazia;   /* consumidor espera aqui quando a fila está vazia */
} Fila;

static Fila fila_entrada;   /* Thread Entrada  -> Thread Relógios */
static Fila fila_saida;     /* Thread Relógios -> Thread Saída    */

static void fila_init(Fila *f) {
    f->ini = f->fim = f->n = 0;
    pthread_mutex_init(&f->mutex, NULL);
    pthread_cond_init(&f->cond_cheia, NULL);
    pthread_cond_init(&f->cond_vazia, NULL);
}

static void fila_destroy(Fila *f) {
    pthread_mutex_destroy(&f->mutex);
    pthread_cond_destroy(&f->cond_cheia);
    pthread_cond_destroy(&f->cond_vazia);
}

/* Chamar com o mutex travado e n > 0 */
static void fila_retirar(Fila *f, Mensagem *m) {
    *m = f->buf[f->ini];
    f->ini = (f->ini + 1) % TAM_FILA;
    f->n--;
    pthread_cond_signal(&f->cond_cheia);
}

static void fila_put(Fila *f, const Mensagem *m) {
    pthread_mutex_lock(&f->mutex);
    while (f->n == TAM_FILA)
        pthread_cond_wait(&f->cond_cheia, &f->mutex);
    f->buf[f->fim] = *m;
    f->fim = (f->fim + 1) % TAM_FILA;
    f->n++;
    pthread_cond_signal(&f->cond_vazia);
    pthread_mutex_unlock(&f->mutex);
}

static void fila_get(Fila *f, Mensagem *m) {
    pthread_mutex_lock(&f->mutex);
    while (f->n == 0)
        pthread_cond_wait(&f->cond_vazia, &f->mutex);
    fila_retirar(f, m);
    pthread_mutex_unlock(&f->mutex);
}

/* Versão não bloqueante: devolve 1 se retirou algo, 0 se a fila estava vazia */
static int fila_try_get(Fila *f, Mensagem *m) {
    int ok = 0;
    pthread_mutex_lock(&f->mutex);
    if (f->n > 0) {
        fila_retirar(f, m);
        ok = 1;
    }
    pthread_mutex_unlock(&f->mutex);
    return ok;
}

/* ------------------------------------------------------------------ */
/* Utilitários                                                         */
/* ------------------------------------------------------------------ */

static void logp(const char *thr, const char *fmt, ...) {
    char corpo[256];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(corpo, sizeof corpo, fmt, ap);
    va_end(ap);
    printf("[P%d][%-8s] %s\n", my_rank, thr, corpo);
    fflush(stdout);
}

static void erro_fatal(const char *msg) {
    fprintf(stderr, "[P%d] ERRO: %s\n", my_rank, msg);
    MPI_Abort(MPI_COMM_WORLD, 1);
}

static Mensagem nova_msg(int tipo, int destino) {
    Mensagem m;
    memset(&m, 0, sizeof m);
    m.tipo = tipo;
    m.origem = my_rank;
    m.destino = destino;
    return m;
}

/* ------------------------------------------------------------------ */
/* Estado do processo (acessado SOMENTE pela Thread de Relógios)       */
/* ------------------------------------------------------------------ */

typedef struct {
    int rotulo;
    int relogio[NP];
} MsgCanal;

/* Só ints: pode ser enviado com MPI_BYTE no MPI_Gather final */
typedef struct {
    int relogio[NP];                 /* estado gravado do processo */
    int n_canal[NP];                 /* n_canal[k]: nº de msgs no canal Pk -> este processo */
    MsgCanal canal[NP][MAX_CANAL];   /* canal[k]: msgs em trânsito no canal Pk -> este processo */
} SnapLocal;

static int relogio[NP];                      /* relógio vetorial do processo */
static Mensagem pend[NP][MAX_PEND];          /* msgs de aplicação recebidas e ainda não consumidas */
static int n_pend[NP];

static SnapLocal snap;                       /* snapshot local */
static int snap_gravou = 0;                  /* já gravou o estado local? */
static int snap_marcador[NP];                /* já chegou o marcador do canal k? */
static int snap_concluido = 0;               /* marcadores de todos os canais de entrada recebidos */

static void canal_registrar(int k, int rotulo, const int *rel) {
    if (snap.n_canal[k] >= MAX_CANAL) erro_fatal("estado do canal excedeu MAX_CANAL");
    MsgCanal *c = &snap.canal[k][snap.n_canal[k]++];
    c->rotulo = rotulo;
    memcpy(c->relogio, rel, sizeof c->relogio);
}

static void enviar_marcadores(void) {
    for (int d = 0; d < NP; d++) {
        if (d == my_rank) continue;
        Mensagem mk = nova_msg(MSG_MARCADOR, d);
        mk.snap_id = SNAP_ID;
        fila_put(&fila_saida, &mk);
        logp("SNAPSHOT", "Marcador enfileirado para envio -> P%d", d);
    }
}

/* Grava o estado local e dispara os marcadores (passo 1 / início do passo 2 do algoritmo) */
static void gravar_estado_local(void) {
    snap_gravou = 1;
    memcpy(snap.relogio, relogio, sizeof relogio);

    /* Msgs que já chegaram mas o roteiro ainda não consumiu: ainda estão "no canal" */
    for (int k = 0; k < NP; k++) {
        if (k == my_rank) continue;
        snap.n_canal[k] = 0;
        for (int i = 0; i < n_pend[k]; i++)
            canal_registrar(k, pend[k][i].rotulo, pend[k][i].relogio);
    }

    logp("SNAPSHOT", "Estado local gravado: " FMT_CLK, CLK(snap.relogio));
    enviar_marcadores();
}

static void imprimir_snapshot_local(void) {
    logp("SNAPSHOT", "==== SNAPSHOT LOCAL CONCLUIDO ====");
    logp("SNAPSHOT", "Estado do processo: " FMT_CLK, CLK(snap.relogio));
    for (int k = 0; k < NP; k++) {
        if (k == my_rank) continue;
        if (snap.n_canal[k] == 0) {
            logp("SNAPSHOT", "Canal P%d->P%d: vazio", k, my_rank);
        } else {
            for (int i = 0; i < snap.n_canal[k]; i++)
                logp("SNAPSHOT", "Canal P%d->P%d: msg '%c' " FMT_CLK, k, my_rank,
                     snap.canal[k][i].rotulo, CLK(snap.canal[k][i].relogio));
        }
    }
}

static void iniciar_snapshot(void) {
    logp("SNAPSHOT", "*** Iniciando snapshot %d (iniciador) ***", SNAP_ID);
    gravar_estado_local();
}

static void tratar_marcador(int origem) {
    logp("SNAPSHOT", "Marcador recebido de P%d", origem);
    if (!snap_gravou) {
        logp("SNAPSHOT", "Primeiro marcador: gravando estado local");
        gravar_estado_local();
    }
    /* Canal origem->este processo: para de gravar; seu estado fica como está */
    snap_marcador[origem] = 1;

    int todos = 1;
    for (int k = 0; k < NP; k++)
        if (k != my_rank && !snap_marcador[k]) todos = 0;
    if (todos) {
        snap_concluido = 1;
        imprimir_snapshot_local();
    }
}

/* Trata um item vindo da fila_entrada */
static void tratar_entrada(const Mensagem *m) {
    if (m->tipo == MSG_MARCADOR) {
        tratar_marcador(m->origem);
        return;
    }

    /* Mensagem de aplicação */
    if (snap_gravou && !snap_marcador[m->origem]) {
        /* Chegou depois de gravar o estado e antes do marcador do canal: faz parte do canal */
        canal_registrar(m->origem, m->rotulo, m->relogio);
        logp("SNAPSHOT", "Msg '%c' de P%d registrada no estado do canal P%d->P%d",
             m->rotulo, m->origem, m->origem, my_rank);
    }
    if (n_pend[m->origem] >= MAX_PEND) erro_fatal("pend excedeu MAX_PEND");
    pend[m->origem][n_pend[m->origem]++] = *m;
}

/* Processa tudo que já está na fila_entrada, sem bloquear */
static void drenar_entrada(void) {
    Mensagem m;
    while (fila_try_get(&fila_entrada, &m))
        tratar_entrada(&m);
}

/* ------------------------------------------------------------------ */
/* Operações do relógio vetorial (executadas pela Thread de Relógios)  */
/* ------------------------------------------------------------------ */

static void passo_evento(char rot) {
    relogio[my_rank]++;
    logp("RELOGIO", "Evento %c          -> " FMT_CLK, rot, CLK(relogio));
}

static void passo_envia(int dest, char rot) {
    relogio[my_rank]++;
    Mensagem m = nova_msg(MSG_APP, dest);
    m.rotulo = rot;
    memcpy(m.relogio, relogio, sizeof relogio);
    fila_put(&fila_saida, &m);          /* a Thread de Saída faz o MPI_Send */
    logp("RELOGIO", "Send %c -> P%d      -> " FMT_CLK, rot, dest, CLK(relogio));
}

static void passo_recebe(int src, char rot) {
    /* Espera uma msg de aplicação vinda de src; trata marcadores/outras origens no caminho */
    while (n_pend[src] == 0) {
        Mensagem it;
        fila_get(&fila_entrada, &it);
        tratar_entrada(&it);
    }
    Mensagem m = pend[src][0];
    for (int i = 0; i < n_pend[src] - 1; i++)
        pend[src][i] = pend[src][i + 1];
    n_pend[src]--;

    relogio[my_rank]++;
    for (int i = 0; i < NP; i++)
        if (relogio[i] < m.relogio[i]) relogio[i] = m.relogio[i];
    logp("RELOGIO", "Recv %c <- P%d (msg '%c') -> " FMT_CLK, rot, src, m.rotulo, CLK(relogio));
}

/* ------------------------------------------------------------------ */
/* Roteiros (mesmo diagrama das etapas anteriores)                     */
/* ------------------------------------------------------------------ */

enum { EVENTO, ENVIA, RECEBE };

typedef struct {
    int tipo;
    int par;        /* destino (ENVIA) ou origem (RECEBE) */
    char rotulo;
} Passo;

static const Passo roteiro_p0[] = {
    {EVENTO, -1, 'a'}, {ENVIA, 1, 'b'}, {RECEBE, 1, 'c'}, {ENVIA, 2, 'd'},
    {RECEBE, 2, 'e'}, {ENVIA, 1, 'f'}, {EVENTO, -1, 'g'}
};
static const Passo roteiro_p1[] = {
    {ENVIA, 0, 'h'}, {RECEBE, 0, 'i'}, {RECEBE, 0, 'j'}
};
static const Passo roteiro_p2[] = {
    {EVENTO, -1, 'k'}, {ENVIA, 0, 'l'}, {RECEBE, 0, 'm'}
};

static const Passo *roteiros[NP] = {roteiro_p0, roteiro_p1, roteiro_p2};
static const int n_passos[NP] = {
    (int)(sizeof roteiro_p0 / sizeof roteiro_p0[0]),
    (int)(sizeof roteiro_p1 / sizeof roteiro_p1[0]),
    (int)(sizeof roteiro_p2 / sizeof roteiro_p2[0])
};

/* ------------------------------------------------------------------ */
/* Threads                                                             */
/* ------------------------------------------------------------------ */

/* Thread de Mensagens de Entrada: MPI -> fila_entrada */
static void *thread_entrada(void *arg) {
    (void)arg;
    while (1) {
        Mensagem m;
        MPI_Status st;
        MPI_Recv(&m, N_INTS_MSG, MPI_INT, MPI_ANY_SOURCE, TAG, MPI_COMM_WORLD, &st);
        if (m.tipo == MSG_FIM) break;           /* mensagem enviada por main para encerrar */
        m.origem = st.MPI_SOURCE;
        fila_put(&fila_entrada, &m);
    }
    return NULL;
}

/* Thread de Mensagens de Saída: fila_saida -> MPI */
static void *thread_saida(void *arg) {
    (void)arg;
    while (1) {
        Mensagem m;
        fila_get(&fila_saida, &m);
        if (m.tipo == MSG_FIM) break;
        MPI_Send(&m, N_INTS_MSG, MPI_INT, m.destino, TAG, MPI_COMM_WORLD);
    }
    return NULL;
}

/* Thread de Relógios Vetoriais: executa o roteiro e o algoritmo de snapshot */
static void *thread_relogios(void *arg) {
    (void)arg;
    const Passo *r = roteiros[my_rank];
    int n = n_passos[my_rank];

    for (int i = 0; i < n; i++) {
        if (my_rank == SNAP_INICIADOR && i == SNAP_APOS_PASSOS)
            iniciar_snapshot();

        switch (r[i].tipo) {
            case EVENTO:  passo_evento(r[i].rotulo);               break;
            case ENVIA:   passo_envia(r[i].par, r[i].rotulo);      break;
            case RECEBE:  passo_recebe(r[i].par, r[i].rotulo);     break;
        }
        sleep(ATRASO_S);
        drenar_entrada();       /* trata marcadores/mensagens que chegaram durante a pausa */
    }

    /* Se o iniciador terminou o roteiro antes do ponto configurado, inicia agora */
    if (my_rank == SNAP_INICIADOR && !snap_gravou)
        iniciar_snapshot();

    /* Roteiro acabou, mas o snapshot pode ainda estar em andamento: continua tratando entrada */
    while (!snap_concluido) {
        Mensagem it;
        fila_get(&fila_entrada, &it);
        tratar_entrada(&it);
    }
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Snapshot global (consolidado no rank 0)                             */
/* ------------------------------------------------------------------ */

static void imprimir_snapshot_global(const SnapLocal *todos) {
    printf("\n================ SNAPSHOT GLOBAL (Chandy/Lamport) ================\n");
    for (int i = 0; i < NP; i++)
        printf("Estado de P%d: " FMT_CLK "\n", i, CLK(todos[i].relogio));

    printf("\n");
    int em_transito = 0;
    for (int i = 0; i < NP; i++) {
        for (int j = 0; j < NP; j++) {
            if (i == j) continue;
            const SnapLocal *dst = &todos[j];      /* canal Pi->Pj é gravado por Pj */
            printf("Canal P%d->P%d: ", i, j);
            if (dst->n_canal[i] == 0) {
                printf("vazio\n");
            } else {
                for (int m = 0; m < dst->n_canal[i]; m++) {
                    printf("[msg '%c' " FMT_CLK "] ", dst->canal[i][m].rotulo, CLK(dst->canal[i][m].relogio));
                    em_transito++;
                }
                printf("\n");
            }
        }
    }

    /* Um corte é consistente se nenhum processo "conhece" mais eventos de Pi do que o próprio Pi
       tinha executado no seu estado gravado: V_j[i] <= V_i[i] para todo i, j. */
    int consistente = 1;
    for (int i = 0; i < NP; i++)
        for (int j = 0; j < NP; j++)
            if (todos[j].relogio[i] > todos[i].relogio[i]) consistente = 0;

    printf("\nMensagens em transito no corte: %d\n", em_transito);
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

    if (provided < MPI_THREAD_MULTIPLE) erro_fatal("MPI sem suporte a MPI_THREAD_MULTIPLE");
    if (comm_sz != NP) erro_fatal("execute com exatamente 3 processos: mpiexec -n 3 ./snapshot");

    fila_init(&fila_entrada);
    fila_init(&fila_saida);
    memset(&snap, 0, sizeof snap);

    MPI_Barrier(MPI_COMM_WORLD);
    if (my_rank == 0)
        printf("\n--- ETAPA 4: SNAPSHOT DE CHANDY/LAMPORT (iniciador: P%d, apos %d passos) ---\n\n",
               SNAP_INICIADOR, SNAP_APOS_PASSOS);
    MPI_Barrier(MPI_COMM_WORLD);

    pthread_t t_entrada, t_saida, t_relogios;
    pthread_create(&t_entrada, NULL, thread_entrada, NULL);
    pthread_create(&t_saida, NULL, thread_saida, NULL);
    pthread_create(&t_relogios, NULL, thread_relogios, NULL);

    /* Quando a Thread de Relógios termina (roteiro + snapshot), nada mais chega nem sai deste
       processo; encerra as outras duas threads. */
    pthread_join(t_relogios, NULL);

    Mensagem fim_saida = nova_msg(MSG_FIM, my_rank);
    fila_put(&fila_saida, &fim_saida);         /* acorda e encerra a Thread de Saída (depois de esvaziar a fila) */
    pthread_join(t_saida, NULL);

    Mensagem fim_entrada = nova_msg(MSG_FIM, my_rank);
    MPI_Send(&fim_entrada, N_INTS_MSG, MPI_INT, my_rank, TAG, MPI_COMM_WORLD);   /* auto-mensagem */
    pthread_join(t_entrada, NULL);

    /* Consolida o snapshot no rank 0 */
    SnapLocal todos[NP];
    MPI_Gather(&snap, (int)sizeof(SnapLocal), MPI_BYTE,
               todos, (int)sizeof(SnapLocal), MPI_BYTE, 0, MPI_COMM_WORLD);
    if (my_rank == 0)
        imprimir_snapshot_global(todos);

    fila_destroy(&fila_entrada);
    fila_destroy(&fila_saida);
    MPI_Finalize();
    return 0;
}