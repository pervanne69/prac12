#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <time.h>

#define NUM_HANDLER_THREADS 3

/* Мьютекс для защиты очереди */
pthread_mutex_t queue_mutex = PTHREAD_MUTEX_INITIALIZER;
/* Мьютекс для условной переменной */
pthread_mutex_t cond_mutex = PTHREAD_MUTEX_INITIALIZER;
/* Условная переменная для сигнализации о новых запросах */
pthread_cond_t got_request = PTHREAD_COND_INITIALIZER;

int num_requests = 0;

struct request {
    int number;
    struct request *next;
};

struct request *requests = NULL;
struct request *last_request = NULL;

/* -------------------------------
   Добавление запроса
--------------------------------- */
void add_request(int request_num) {
    struct request *a_request = malloc(sizeof(struct request));
    if (!a_request) {
        fprintf(stderr, "add_request: out of memory\n");
        exit(1);
    }
    a_request->number = request_num;
    a_request->next = NULL;

    /* Защита очереди */
    pthread_mutex_lock(&queue_mutex);
    if (num_requests == 0) {
        requests = last_request = a_request;
    } else {
        last_request->next = a_request;
        last_request = a_request;
    }
    num_requests++;
    pthread_mutex_unlock(&queue_mutex);

    /* Сигнализация потокам-обработчикам */
    pthread_mutex_lock(&cond_mutex);
    pthread_cond_signal(&got_request);
    pthread_mutex_unlock(&cond_mutex);
}

/* -------------------------------
   Получение запроса
--------------------------------- */
struct request *get_request() {
    struct request *a_request = NULL;
    pthread_mutex_lock(&queue_mutex);
    if (num_requests > 0) {
        a_request = requests;
        requests = requests->next;
        if (!requests) last_request = NULL;
        num_requests--;
    }
    pthread_mutex_unlock(&queue_mutex);
    return a_request;
}

/* -------------------------------
   Обработка одного запроса
--------------------------------- */
void handle_request(struct request *r, int thread_id) {
    if (r) {
        printf("[Thread %d] Обрабатываю запрос %d\n", thread_id, r->number);
        fflush(stdout);
    }
}

/* -------------------------------
   Цикл потоков-обработчиков
--------------------------------- */
void *handle_requests_loop(void *data) {
    int thread_id = *((int *)data);
    while (1) {
        struct request *r = get_request();

        if (!r) {
            /* Нет задач — ждём сигнал */
            pthread_mutex_lock(&cond_mutex);
            printf("[Thread %d] Нет задач, жду...\n", thread_id);
            pthread_cond_wait(&got_request, &cond_mutex);
            pthread_mutex_unlock(&cond_mutex);
            continue;
        }

        handle_request(r, thread_id);
        free(r);
        sleep(1); // имитация обработки
    }
    return NULL;
}

/* -------------------------------
   Поток-генератор
--------------------------------- */
void *producer(void *arg) {
    int id = *((int *)arg);
    for (int i = 0; i < 20; i++) {
        sleep(rand() % 3 + 1);
        int task_num = rand() % 1000;
        printf("[Producer %d] Генерирую задачу %d\n", id, task_num);
        add_request(task_num);
    }
    return NULL;
}

/* -------------------------------
   MAIN
--------------------------------- */
int main() {
    srand(time(NULL));

    pthread_t handlers[NUM_HANDLER_THREADS];
    int thread_ids[NUM_HANDLER_THREADS];

    pthread_t prod1, prod2;
    int prod_id1 = 1, prod_id2 = 2;

    /* создаем обработчики */
    for (int i = 0; i < NUM_HANDLER_THREADS; i++) {
        thread_ids[i] = i + 1;
        pthread_create(&handlers[i], NULL, handle_requests_loop, &thread_ids[i]);
    }

    /* создаем генераторы */
    pthread_create(&prod1, NULL, producer, &prod_id1);
    pthread_create(&prod2, NULL, producer, &prod_id2);

    /* ждем завершения генераторов */
    pthread_join(prod1, NULL);
    pthread_join(prod2, NULL);

    printf("Все задачи сгенерированы. Программа завершена.\n");
    return 0;
}