
#include <stdio.h>
#include <stdlib.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

#define PIPE_NAME "/tmp/rt_temp_pipe"

int main() {
    char buffer[256];

    mkfifo(PIPE_NAME, 0666);

    FILE *log = fopen("temperature_log.csv", "w");

    if (log == NULL) {
        printf("Could not open log file.\n");
        return 1;
    }

    fprintf(log, "time_ms,thread,task,period_ms,start_ms,finish_ms,exec_time_ms,sleep_time_ms,lateness_ms,temp_f,deadline_miss\n");
    fflush(log);

    printf("Logger running...\n");

    int fd = open(PIPE_NAME, O_RDONLY);

    while (1) {
        int n = read(fd, buffer, sizeof(buffer) - 1);

        if (n > 0) {
            buffer[n] = '\0';
            printf("%s", buffer);
            fprintf(log, "%s", buffer);
            fflush(log);
        }
    }

    close(fd);
    fclose(log);

    return 0;
}

