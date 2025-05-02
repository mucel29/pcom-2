#ifndef CONTEXT_H
#define CONTEXT_H

#include <stdint.h>

#define ID_SIZE 16

typedef enum {
    CONN_UDP,
    CONN_TCP
} connection_type_t;

typedef struct {
    connection_type_t type;
    int sock;
    uint32_t ip;
    uint16_t port;
    char id[ID_SIZE];

} context_t;

#endif //CONTEXT_H
