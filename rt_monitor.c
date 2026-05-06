#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <time.h>
#include <unistd.h>
#include <fcntl.h>
#include <string.h>
#include <sched.h>
#include <sys/mman.h>

#define NUM_PROBES 3
#define PIPE_NAME "/tmp/rt_temp_pipe"
#define EVENT_THRESHOLD 80.0

typedef struct {
    int probe_num;
    int period_ms;
    int priority;
    char device_path[128];
} task_info_t;

pthread_mutex_t lock;
float temps[NUM_PROBES];
int misses[NUM_PROBES];
int event_flags[NUM_PROBES];

long long program_start;

long long now_ms() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL;
}

void set_realtime(int priority) {
    struct sched_param param;
    param.sched_priority = priority;

    if (sched_setscheduler(0, SCHED_FIFO, &param) != 0) {
        perror("sched_setscheduler failed. Run with sudo");
    }
}

float read_temp_f(char *device_path) {
    FILE *fp;
    char line1[128], line2[128];
    char *temp_ptr;
    int temp_milli;

    fp = fopen(device_path, "r");
    if (fp == NULL) return -999.0;

    fgets(line1, sizeof(line1), fp);
    fgets(line2, sizeof(line2), fp);
    fclose(fp);

    if (strstr(line1, "YES") == NULL) return -999.0;

    temp_ptr = strstr(line2, "t=");
    if (temp_ptr == NULL) return -999.0;

    temp_milli = atoi(temp_ptr + 2);

    float temp_c = temp_milli / 1000.0;
    float temp_f = (temp_c * 9.0 / 5.0) + 32.0;

    return temp_f;
}

void write_pipe(char *msg) {
    int fd = open(PIPE_NAME, O_WRONLY | O_NONBLOCK);

    if (fd >= 0) {
        write(fd, msg, strlen(msg));
        close(fd);
    }
}

void *temp_task(void *arg) {
    task_info_t *info = (task_info_t *)arg;

    set_realtime(info->priority);

    long long next_release = now_ms();

    while (1) {
        long long actual_start = now_ms();
        long long relative_start = actual_start - program_start;

        float temp = read_temp_f(info->device_path);

        long long finish = now_ms();
        long long relative_finish = finish - program_start;

        long long exec_time = finish - actual_start;
        long long lateness = actual_start - next_release;

        int deadline_miss = 0;

        if (exec_time > info->period_ms) {
            deadline_miss = 1;
        }

        pthread_mutex_lock(&lock);

        temps[info->probe_num - 1] = temp;

        if (deadline_miss) {
            misses[info->probe_num - 1]++;
        }

        pthread_mutex_unlock(&lock);

        long long sleep_time = info->period_ms - exec_time;

        char msg[256];
        sprintf(msg,
                "%lld,thread%d,probe%d,%d,%lld,%lld,%lld,%lld,%lld,%.2f,%d\n",
                relative_finish,
                info->probe_num,
                info->probe_num,
                info->period_ms,
                relative_start,
                relative_finish,
                exec_time,
                sleep_time,
                lateness,
                temp,
                deadline_miss);

        write_pipe(msg);

        next_release += info->period_ms;

        if (sleep_time > 0) {
            usleep(sleep_time * 1000);
        } else {
            usleep(1000);
        }
    }

    return NULL;
}

void *event_task(void *arg) {
    set_realtime(50);

    while (1) {
        float local_temps[NUM_PROBES];

        pthread_mutex_lock(&lock);
        local_temps[0] = temps[0];
        local_temps[1] = temps[1];
        local_temps[2] = temps[2];
        pthread_mutex_unlock(&lock);

        long long time = now_ms() - program_start;

        for (int i = 0; i < NUM_PROBES; i++) {
            if (local_temps[i] > EVENT_THRESHOLD && event_flags[i] == 0) {
                char msg[256];

                sprintf(msg,
                        "%lld,event,probe%d,temp_above_%.0fF,100,0,0,0,0,0,%.2f,0\n",
                        time,
                        i + 1,
                        EVENT_THRESHOLD,
                        local_temps[i]);

                write_pipe(msg);

                pthread_mutex_lock(&lock);
                event_flags[i] = 1;
                pthread_mutex_unlock(&lock);
            }

            if (local_temps[i] <= EVENT_THRESHOLD) {
                pthread_mutex_lock(&lock);
                event_flags[i] = 0;
                pthread_mutex_unlock(&lock);
            }
        }

        usleep(100000);
    }

    return NULL;
}

void *display_task(void *arg) {
    set_realtime(40);

    while (1) {
        pthread_mutex_lock(&lock);

        printf("\033[2J\033[H");
        printf("Real-Time Multi-Threaded Temperature Monitor\n");
        printf("--------------------------------------------\n");
        printf("Probe 1 Thread: 1000 ms period | %.2f F | misses: %d", temps[0], misses[0]);
        if (temps[0] > EVENT_THRESHOLD) printf(" | EVENT");
        printf("\n");

        printf("Probe 2 Thread: 1500 ms period | %.2f F | misses: %d", temps[1], misses[1]);
        if (temps[1] > EVENT_THRESHOLD) printf(" | EVENT");
        printf("\n");

        printf("Probe 3 Thread: 2000 ms period | %.2f F | misses: %d", temps[2], misses[2]);
        if (temps[2] > EVENT_THRESHOLD) printf(" | EVENT");
        printf("\n");

        printf("\nEvent Thread: 100 ms period | threshold: %.0f F\n", EVENT_THRESHOLD);
        printf("Display Thread: 500 ms period\n");
        printf("Time running: %lld ms\n", now_ms() - program_start);
        printf("\nCtrl+C to stop\n");

        pthread_mutex_unlock(&lock);

        char msg[128];
        sprintf(msg, "%lld,display,display,500,0,0,0,500,0,0,0\n",
                now_ms() - program_start);
        write_pipe(msg);

        usleep(500000);
    }

    return NULL;
}

int main() {
    pthread_t t1, t2, t3, display, event_thread;

    mlockall(MCL_CURRENT | MCL_FUTURE);

    pthread_mutex_init(&lock, NULL);

    temps[0] = 0;
    temps[1] = 0;
    temps[2] = 0;

    misses[0] = 0;
    misses[1] = 0;
    misses[2] = 0;

    event_flags[0] = 0;
    event_flags[1] = 0;
    event_flags[2] = 0;

    program_start = now_ms();

    task_info_t probe1 = {
        1,
        1000,
        80,
        "/sys/bus/w1/devices/28-000000b28a8e/w1_slave"
    };

    task_info_t probe2 = {
        2,
        1500,
        70,
        "/sys/bus/w1/devices/28-000000b2906d/w1_slave"
    };

    task_info_t probe3 = {
        3,
        2000,
        60,
        "/sys/bus/w1/devices/28-000000b96965/w1_slave"
    };

    pthread_create(&t1, NULL, temp_task, &probe1);
    pthread_create(&t2, NULL, temp_task, &probe2);
    pthread_create(&t3, NULL, temp_task, &probe3);
    pthread_create(&display, NULL, display_task, NULL);
    pthread_create(&event_thread, NULL, event_task, NULL);

    pthread_join(t1, NULL);
    pthread_join(t2, NULL);
    pthread_join(t3, NULL);
    pthread_join(display, NULL);
    pthread_join(event_thread, NULL);

    pthread_mutex_destroy(&lock);

    return 0;
}
