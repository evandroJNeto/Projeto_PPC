/*
 * Etapa 3 - Relógios Vetoriais + Produtor/Consumidor (MPI + pthreads)
 *
 * Integra a Etapa 1 (relógios vetoriais) com a Etapa 2 (produtor/consumidor).
 * Cada processo MPI possui 3 threads ligadas por 2 filas:
 *
 *   MPI -> [Thread Receptora] -> fila_recepcao -> [Thread Central] -> fila_envio -> [Thread Emissora] -> MPI
 *
 *  - Thread Receptora: recebe qualquer relógio enviado ao processo (MPI_Recv com MPI_ANY_SOURCE)
 *    e o coloca na fila de recepção.                     -> PRODUTORA da fila de recepção
 *  - Thread Central: executa o fluxo de operações (EVENT, SEND, RECEIVE) do diagrama.
 *      SEND    : coloca o relógio na fila de envio (não chama MPI_Send).
 *      RECEIVE : retira QUALQUER relógio da fila de recepção (não é fixo; não chama MPI_Recv).
 *                                                         -> CONSUMIDORA da fila de recepção
 *                                                         -> PRODUTORA da fila de envio
 *  - Thread Emissora: retira cada relógio da fila de envio e o envia via MPI_Send ao destinatário.
 *                                                         -> CONSUMIDORA da fila de envio
 *
 * Cada fila é controlada de forma independente: 1 mutex + 2 variáveis de condição
 * (fila cheia e fila vazia), como na Etapa 2.
 *
 * Compilação: mpicc -g -Wall -o prod_cons_mpi prod_cons_mpi.c -lpthread
 * Execução:   mpiexec -n 3 --oversubscribe ./prod_cons_mpi
 *
 * Sem pausas entre as operações (deixa mais visível o RECEIVE não fixo):
 *   mpicc -g -Wall -DATRASO_S=0 -o prod_cons_mpi prod_cons_mpi.c -lpthread
 */

#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>

#define NP          3   /* número de processos */
#define TAM_FILA    5   /* capacidade de cada fila (produtor/consumidor) */
#define TAG_RELOGIO 0   /* tag das mensagens com relógio */
#define TAG_FIM     1   /* tag usada só para encerrar a thread receptora */
#ifndef ATRASO_S
#define ATRASO_S    1   /* pausa entre as operações da thread central (segundos); -DATRASO_S=0 remove */
#endif

/* ------------------------------------------------------------------ */
/* Relógio vetorial                                                    */
/* ------------------------------------------------------------------ */

typedef struct {
    int p[NP];      /* relógio vetorial */
    int origem;     /* quem enviou (preenchido pela thread receptora) */
    int destino;    /* para quem enviar (usado na fila de envio; -1 = encerrar) */
} Clock;

static int my_rank, comm_sz;
static int relogio[NP];  /* relógio do processo: só a thread central lê/escreve */

/* ------------------------------------------------------------------ */
/* Fila Produtor/Consumidor (buffer circular)                          */
/* ------------------------------------------------------------------ */

typedef struct {
    const char *nome;
    Clock buf[TAM_FILA];
    int ini, fim, count;
    pthread_mutex_t mutex;
    pthread_cond_t condFull;    /* produtor espera aqui quando a fila está cheia */
    pthread_cond_t condEmpty;   /* consumidor espera aqui quando a fila está vazia */
} Fila;

static Fila fila_recepcao;  /* Thread Receptora -> Thread Central  */
static Fila fila_envio;     /* Thread Central   -> Thread Emissora */

static void fila_init(Fila *f, const char *nome) {
    f->nome = nome;
    f->ini = f->fim = f->count = 0;
    pthread_mutex_init(&f->mutex, NULL);
    pthread_cond_init(&f->condFull, NULL);
    pthread_cond_init(&f->condEmpty, NULL);
}

static void fila_destroy(Fila *f) {
    pthread_mutex_destroy(&f->mutex);
    pthread_cond_destroy(&f->condFull);
    pthread_cond_destroy(&f->condEmpty);
}

/* Produtor: coloca um relógio na fila (bloqueia se estiver cheia) */
static void submitClock(Fila *f, Clock c) {
    pthread_mutex_lock(&f->mutex);
    while (f->count == TAM_FILA) {
        printf("[P%d] >>> %s CHEIA! Produtor bloqueado.\n", my_rank, f->nome);
        fflush(stdout);
        pthread_cond_wait(&f->condFull, &f->mutex);
    }
    f->buf[f->fim] = c;
    f->fim = (f->fim + 1) % TAM_FILA;
    f->count++;
    pthread_cond_signal(&f->condEmpty);
    pthread_mutex_unlock(&f->mutex);
}

/* Consumidor: retira um relógio da fila (bloqueia se estiver vazia) */
static Clock getClock(Fila *f) {
    pthread_mutex_lock(&f->mutex);
    while (f->count == 0) {
        printf("[P%d] >>> %s VAZIA! Consumidor bloqueado.\n", my_rank, f->nome);
        fflush(stdout);
        pthread_cond_wait(&f->condEmpty, &f->mutex);
    }
    Clock c = f->buf[f->ini];
    f->ini = (f->ini + 1) % TAM_FILA;
    f->count--;
    pthread_cond_signal(&f->condFull);
    pthread_mutex_unlock(&f->mutex);
    return c;
}

/* ------------------------------------------------------------------ */
/* Operações do relógio vetorial (executadas pela Thread Central)      */
/* ------------------------------------------------------------------ */

static void imprime(const char *acao) {
    printf("[P%d][CENTRAL ] %-22s -> (%d, %d, %d)\n",
           my_rank, acao, relogio[0], relogio[1], relogio[2]);
    fflush(stdout);
}

static void Event(void) {
    relogio[my_rank]++;
    imprime("EVENT");
}

static void Send(int destino) {
    relogio[my_rank]++;
    Clock c;
    memcpy(c.p, relogio, sizeof relogio);
    c.origem = my_rank;
    c.destino = destino;
    submitClock(&fila_envio, c);          /* a Thread Emissora faz o MPI_Send */

    char acao[32];
    snprintf(acao, sizeof acao, "SEND -> P%d", destino);
    imprime(acao);
}

static void Receive(void) {
    Clock c = getClock(&fila_recepcao);   /* qualquer relógio da fila: RECEIVE não é fixo */
    relogio[my_rank]++;
    for (int i = 0; i < NP; i++)
        if (c.p[i] > relogio[i]) relogio[i] = c.p[i];

    char acao[32];
    snprintf(acao, sizeof acao, "RECEIVE <- P%d (%d,%d,%d)", c.origem, c.p[0], c.p[1], c.p[2]);
    imprime(acao);
}

/* ------------------------------------------------------------------ */
/* Threads                                                             */
/* ------------------------------------------------------------------ */

/* Thread Central: fluxo de operações do diagrama */
static void *threadCentral(void *arg) {
    (void)arg;
    if (my_rank == 0) {
        Event();      sleep(ATRASO_S);
        Send(1);      sleep(ATRASO_S);
        Receive();    sleep(ATRASO_S);
        Send(2);      sleep(ATRASO_S);
        Receive();    sleep(ATRASO_S);
        Send(1);      sleep(ATRASO_S);
        Event();
    } else if (my_rank == 1) {
        Send(0);      sleep(ATRASO_S);
        Receive();    sleep(ATRASO_S);
        Receive();
    } else if (my_rank == 2) {
        Event();      sleep(ATRASO_S);
        Send(0);      sleep(ATRASO_S);
        Receive();
    }
    return NULL;
}

/* Thread Receptora: MPI -> fila de recepção */
static void *threadReceptora(void *arg) {
    (void)arg;
    while (1) {
        int buf[NP];
        MPI_Status st;
        MPI_Recv(buf, NP, MPI_INT, MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &st);
        if (st.MPI_TAG == TAG_FIM) break;

        Clock c;
        memcpy(c.p, buf, sizeof buf);
        c.origem = st.MPI_SOURCE;
        c.destino = my_rank;
        printf("[P%d][RECEPTOR] recebeu de P%d (%d, %d, %d) -> fila de recepcao\n",
               my_rank, c.origem, c.p[0], c.p[1], c.p[2]);
        fflush(stdout);
        submitClock(&fila_recepcao, c);
    }
    return NULL;
}

/* Thread Emissora: fila de envio -> MPI */
static void *threadEmissora(void *arg) {
    (void)arg;
    while (1) {
        Clock c = getClock(&fila_envio);
        if (c.destino < 0) break;          /* sentinela de encerramento */
        MPI_Send(c.p, NP, MPI_INT, c.destino, TAG_RELOGIO, MPI_COMM_WORLD);
        printf("[P%d][EMISSOR ] enviou para P%d (%d, %d, %d)\n",
               my_rank, c.destino, c.p[0], c.p[1], c.p[2]);
        fflush(stdout);
    }
    return NULL;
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
        if (my_rank == 0) fprintf(stderr, "Execute com 3 processos: mpiexec -n 3 ./prod_cons_mpi\n");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    fila_init(&fila_recepcao, "Fila de recepcao");
    fila_init(&fila_envio, "Fila de envio");

    if (my_rank == 0) printf("\n--- ETAPA 3: RELOGIOS VETORIAIS + PRODUTOR/CONSUMIDOR ---\n\n");
    MPI_Barrier(MPI_COMM_WORLD);

    pthread_t t_receptora, t_central, t_emissora;
    pthread_create(&t_receptora, NULL, threadReceptora, NULL);
    pthread_create(&t_emissora, NULL, threadEmissora, NULL);
    pthread_create(&t_central, NULL, threadCentral, NULL);

    /* 1) Espera a thread central terminar o fluxo de operações */
    pthread_join(t_central, NULL);

    /* 2) Encerra a thread emissora depois que ela esvaziar a fila de envio */
    Clock fim = {{0, 0, 0}, my_rank, -1};
    submitClock(&fila_envio, fim);
    pthread_join(t_emissora, NULL);

    /* 3) Encerra a thread receptora: todo relógio destinado a este processo já foi
          consumido pelos RECEIVEs, então basta acordá-la com uma auto-mensagem. */
    int vazio[NP] = {0, 0, 0};
    MPI_Send(vazio, NP, MPI_INT, my_rank, TAG_FIM, MPI_COMM_WORLD);
    pthread_join(t_receptora, NULL);

    MPI_Barrier(MPI_COMM_WORLD);
    printf("[P%d] Relogio final: (%d, %d, %d)\n", my_rank, relogio[0], relogio[1], relogio[2]);
    fflush(stdout);

    fila_destroy(&fila_recepcao);
    fila_destroy(&fila_envio);
    MPI_Finalize();
    return 0;
}
