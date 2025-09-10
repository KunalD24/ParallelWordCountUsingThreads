// Implement a parallel word count utility that splits a large text file among multiple threads and aggregates results.
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <ctype.h>
#include <string.h>

#define QUEUE_SIZE 8
#define WORKER_COUNT 4
#define CHUNK_SIZE 1024

typedef struct 
{
    int id;
    char *chunk;
    size_t length;
} request_t;

static request_t queue[QUEUE_SIZE];
static int q_head = 0, q_tail = 0, q_count = 0;

static pthread_mutex_t q_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t q_not_empty = PTHREAD_COND_INITIALIZER;
static pthread_cond_t q_not_full = PTHREAD_COND_INITIALIZER;

static long total_words = 0;
static pthread_mutex_t count_mutex = PTHREAD_MUTEX_INITIALIZER;

void enqueue(request_t req) 
{
    pthread_mutex_lock(&q_mutex);
    while (q_count == QUEUE_SIZE)
    pthread_cond_wait(&q_not_full, &q_mutex);

    queue[q_tail] = req;
    q_tail = (q_tail + 1) % QUEUE_SIZE;
    q_count++;

    pthread_cond_signal(&q_not_empty);
    pthread_mutex_unlock(&q_mutex);
}

request_t dequeue() 
{
    pthread_mutex_lock(&q_mutex);
    while (q_count == 0)
    pthread_cond_wait(&q_not_empty, &q_mutex);

    request_t req = queue[q_head];
    q_head = (q_head + 1) % QUEUE_SIZE;
    q_count--;

    pthread_cond_signal(&q_not_full);
    pthread_mutex_unlock(&q_mutex);

    return req;
}

long count_words_in_chunk(const char *buf, size_t len) 
{
    long count = 0;
    int in_word = 0;

    for (size_t i = 0; i < len; i++) 
    {
        if (isspace((unsigned char)buf[i])) 
        {
            in_word = 0;
        } 
        else if (!in_word) 
        {
            in_word = 1;
            count++;
        }
    }
    return count;
}

void *worker_thread(void *arg) 
{
    while (1) 
    {
        request_t req = dequeue();
        if (req.id == -1) break;

        long wc = count_words_in_chunk(req.chunk, req.length);

        pthread_mutex_lock(&count_mutex);
        total_words += wc;
        pthread_mutex_unlock(&count_mutex);

        free(req.chunk);
    }
    return NULL;
}

int main(int argc, char *argv[]) 
{
    if (argc < 2) 
    {
        printf("Usage: %s filename\n", argv[0]);
        return 1;
    }

    FILE *fp = fopen(argv[1], "r");
    if (!fp) 
    {
        perror("open");
        return 1;
    }

    pthread_t workers[WORKER_COUNT];
    for (int i = 0; i < WORKER_COUNT; i++) 
    {
        pthread_create(&workers[i], NULL, worker_thread, NULL);
    }
    int req_id = 0;
    while (1) 
    {
        char *buf = malloc(CHUNK_SIZE);
        size_t bytes = fread(buf, 1, CHUNK_SIZE, fp);
        if (bytes == 0) 
        {
            free(buf);
            break;
        }

        request_t req = { .id = ++req_id, .chunk = buf, .length = bytes };
        enqueue(req);
    }
    fclose(fp);

    for (int i = 0; i < WORKER_COUNT; i++) 
    {
        request_t signal = { .id = -1, .chunk = NULL, .length = 0 };
        enqueue(signal);
    }

    for (int i = 0; i < WORKER_COUNT; i++) 
    {
        pthread_join(workers[i], NULL);
    }

    printf("Total words: %ld\n", total_words);
return 0;
}