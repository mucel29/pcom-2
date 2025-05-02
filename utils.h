#ifndef UTILS_H
#define UTILS_H

#define ENABLE_LOGGING

#define DIE(condition, msg, ...) {                                                         \
        if ((condition)) {                                                                 \
            fprintf(stderr, "[(%s:%d)]: " msg "\n", __FILE__, __LINE__, ##__VA_ARGS__);    \
            perror("");                                                                    \
            exit(1);                                                                       \
        }                                                                                  \
    }


#ifdef ENABLE_LOGGING
    #define LOG(msg, ...) {                                                                              \
        fprintf(stdout, "[(%s:%d)] (%s): " msg "\n", __FILE__, __LINE__, __func__, ##__VA_ARGS__);       \
        fflush(stdout);                                                                                  \
    }
#else
    #define LOG(msg, ...)
#endif

#endif //UTILS_H

