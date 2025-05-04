#ifndef MESSAGE_H
#define MESSAGE_H

#include <stddef.h>
#include <unistd.h>

#include "context.h"

#define TOPIC_SIZE 50
#define PAYLOAD_SIZE 1500

typedef enum {
    ESTABLISH,
    SUBSCRIBE,
    UNSUBSCRIBE,
    PUBLISH
} message_type_t;

typedef enum {
    INT,
    SHORT_REAL, // * 100
    FLOAT, // uint8 (sign) + uint32 (int + decimal) + uint8 (10^ -exponent)
    STRING
} payload_type_t;

typedef struct {
    message_type_t type;
    char topic[TOPIC_SIZE + 1];
    payload_type_t payload_type;
    char payload[PAYLOAD_SIZE + 1];
    struct {
        uint32_t address;
        uint16_t port;
    } source;
} message_t;

ssize_t recv_tcp(const int sock, char *buffer, size_t size);
ssize_t send_tcp(const int sock, const char *buffer, size_t size);

ssize_t recv_message(const int sock, const connection_type_t conn_type, message_t *message);
ssize_t send_message(const int sock, const connection_type_t conn_type, const message_t *message);

void decode_message(const char *buffer, message_t *message);
void encode_message(char *buffer, const message_t *message);

char *print_message(const message_t *message);

#endif //MESSAGE_H
