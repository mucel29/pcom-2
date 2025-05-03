#ifndef UTILS_H
#define UTILS_H

// #define ENABLE_LOGGING

#define MAX_POLL 20
#define BUFFER_SIZE 2048

#define DIE(condition, msg, ...) {                                                                         \
        if ((condition)) {                                                                                 \
            fprintf(stderr, "[%s:%d] (%s): " msg "\n", __FILE__, __LINE__, __func__, ##__VA_ARGS__);       \
            perror("");                                                                                    \
            exit(1);                                                                                       \
        }                                                                                                  \
    }


#ifdef ENABLE_LOGGING
    #define LOG(msg, ...) {                                                                              \
        fprintf(stderr, "[%s:%d] (%s): " msg "\n", __FILE__, __LINE__, __func__, ##__VA_ARGS__);         \
    }
#else
    #define LOG(msg, ...)
#endif

#endif //UTILS_H

