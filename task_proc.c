#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <time.h>

#define NUM_HANDLER_THREADS 3

/* Рекурсивный мьютекс для защиты очереди запросов */
pthread_mutex_t request_mutex;

/* Условная переменная для уведомления о новых запросах */
pthread_cond_t got_request = PTHREAD_COND_INITIALIZER;

/* Количество ожидающих запросов */
int num_requests = 0;

/* Структура одного запроса */
struct request {
    int number;
    struct request* next;
};

/* Очередь запросов (связанный список) */
struct request* requests = NULL;
struct request* last_request = NULL;

/* -------------------------------
   Добавление запроса в очередь
   ------------------------------- */
void add_request(int request_num) {
    struct request* a_request = (struct request*)malloc(sizeof(struct request));
    if (!a_request) {
        fprintf(stderr, "add_request: out of memory\n");
        exit(1);
    }
    a_request->number = request_num;
    a_request->next = NULL;

    pthread_mutex_lock(&request_mutex);

    if (num_requests == 0) {
        requests = a_request;
        last_request = a_request;
    } else {
        last_request->next = a_request;
        last_request = a_request;
    }

    num_requests++;

    pthread_mutex_unlock(&request_mutex);

    pthread_cond_signal(&got_request); // пробуждаем один поток-обработчик
}

/* -------------------------------
   Получение запроса из очереди
   ------------------------------- */
struct request* get_request() {
    struct request* a_request;

    pthread_mutex_lock(&request_mutex);

    if (num_requests > 0) {
        a_request = requests;
        requests = a_request->next;
        if (requests == NULL) last_request = NULL;
        num_requests--;
    } else {
        a_request = NULL;
    }

    pthread_mutex_unlock(&request_mutex);
    return a_request;
}

/* -------------------------------
   Обработка одного запроса
   ------------------------------- */
void handle_request(struct request* a_request, int thread_id) {
    if (a_request) {
        printf("[Thread %d] Обрабатываю запрос %d\n", thread_id, a_request->number);
        fflush(stdout);
    }
}

/* -------------------------------
   Бесконечный цикл обработки запросов
   ------------------------------- */
void* handle_requests_loop(void* data) {
    int thread_id = *((int*)data);
    struct request* a_request;

    while (1) {
        pthread_mutex_lock(&request_mutex);

        while (num_requests == 0) {
            printf("[Thread %d] Нет задач, жду...\n", thread_id);
            pthread_cond_wait(&got_request, &request_mutex);
        }

        a_request = get_request();

        pthread_mutex_unlock(&request_mutex);

        handle_request(a_request, thread_id);
        free(a_request);
        sleep(1); // имитация обработки
    }

    return NULL;
}

/* -------------------------------
   Поток-генератор задач
   ------------------------------- */
void* producer(void* arg) {
    int id = *((int*)arg);

    for (int i = 0; i < 20; i++) {
        sleep(rand() % 3 + 1); // случайная задержка
        int task_num = rand() % 1000;
        printf("[Producer %d] Генерирую задачу %d\n", id, task_num);
        add_request(task_num);
    }

    return NULL;
}

/* -------------------------------
   Main
   ------------------------------- */
int main() {
    srand(time(NULL));

    /* Инициализация рекурсивного мьютекса для macOS */
    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
    pthread_mutexattr_settype(&attr, PTHREAD_MUTEX_RECURSIVE);
    pthread_mutex_init(&request_mutex, &attr);
    pthread_mutexattr_destroy(&attr);

    pthread_t handlers[NUM_HANDLER_THREADS];
    int thread_ids[NUM_HANDLER_THREADS];

    pthread_t prod1, prod2;
    int prod_id1 = 1, prod_id2 = 2;

    // Создаём потоки-обработчики
    for (int i = 0; i < NUM_HANDLER_THREADS; i++) {
        thread_ids[i] = i + 1;
        pthread_create(&handlers[i], NULL, handle_requests_loop, &thread_ids[i]);
    }

    // Создаём потоки-генераторы
    pthread_create(&prod1, NULL, producer, &prod_id1);
    pthread_create(&prod2, NULL, producer, &prod_id2);

    // Ждём завершения генераторов (обработчики работают бесконечно)
    pthread_join(prod1, NULL);
    pthread_join(prod2, NULL);

    printf("Все задачи сгенерированы. Программа завершена.\n");
    return 0;
}