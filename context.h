#ifndef CONTEXT_H
#define CONTEXT_H

#include <stdint.h>

#define CLIENT_ID_LEN 10
#define SEND_BUFFER_SIZE 8192

typedef enum {
    CONN_UDP,
    CONN_TCP
} connection_type_t;

typedef struct {
    connection_type_t type;
    int sock;
    uint32_t ip;
    uint16_t port;
    char id[CLIENT_ID_LEN + 1];
} context_t;

#endif //CONTEXT_H
