# Projeto PPC

Alunos: Evandro José dos Santos Neto, Kelvin Fagundes Gomes de Souza e Mizael Paris Leite

Este repositório contém a Etapa 1, Etapa 2 e 3 do trabalho referente a disciplina de Programação Paralela e Concorrente.

## Produtor-Consumidor (prod_cons.c)

Produtores e consumidores (3 de cada) trocam relógios vetoriais por uma fila de tamanho 5, sincronizada com mutex e variáveis de condição. Mude CENARIO no código para escolher:

1: fila cheia (produtores bloqueiam)
2: fila vazia (consumidores bloqueiam)

gcc -g -Wall -o prod_cons prod_cons.c -lpthread
./prod_cons

O programa roda em loop infinito; encerre com Ctrl+C.
Etapa 3) Código dos Relógios vetoriais foi adaptado para o produtor-consumidor a fim de integrar os dois
## Snapshots de Chandy/Lamport (snapshots_chandy_lamport.c)

Etapa 4:Implementação do algoritmo de snapshot de Chandy/Lamport sobre os relógios vetoriais, com 3 processos MPI.

### Arquitetura

Cada processo MPI possui três threads ligadas por duas filas no modelo Produtor/Consumidor (mutex + variáveis de condição):

![[Pasted image 20261216080637.png]]

- **Thread de Entrada:** faz apenas `MPI_Recv` (de qualquer origem) e coloca a mensagem na `fila_entrada`.
- **Thread de Relógios Vetoriais:** é a dona do relógio. Executa o roteiro de eventos, envios e recebimentos (mesmo diagrama da Etapa 2), trata os marcadores e grava o snapshot.
- **Thread de Saída:** retira mensagens da `fila_saida` e faz `MPI_Send`.