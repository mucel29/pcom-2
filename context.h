#ifndef CONTEXT_H
#define CONTEXT_H

#include <stdint.h>

#define ID_SIZE 16
#define SEND_BUFFER_SIZE 8192

typedef enum {
    CONN_UDP,
    CONN_TCP
} connection_type_t;

typedef struct {
    connection_type_t type;
    int sock;
    int epoll_fd;
    uint32_t ip;
    uint16_t port;
    char id[ID_SIZE];

    char send_buffer[SEND_BUFFER_SIZE];
    size_t send_buffer_len;
    size_t send_buffer_pos;

} context_t;

#endif //CONTEXT_H
