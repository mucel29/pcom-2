#ifndef MESSAGE_H
#define MESSAGE_H

#include <stddef.h>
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
    FLOAT, // 1 sign byte + uint32 (int + decimal) + uint8 (10^ -exponent)
    STRING
} payload_type_t;

typedef struct {
    message_type_t type;
    char topic[TOPIC_SIZE + 1];
    payload_type_t payload_type;
    char payload[PAYLOAD_SIZE];
    struct {
        uint32_t address;
        uint16_t port;
    } source;
} message_t;

int recv_tcp(int sock, char *buffer, size_t size);
int send_tcp(int sock, context_t *ctx, char *buffer, size_t size);

int recv_message(int sock, connection_type_t conn_type, message_t *message);
int send_message(int sock, context_t *ctx, connection_type_t conn_type, message_t *message);

void decode_message(char *buffer, message_t *message);
void encode_message(char *buffer, message_t *message);

char *print_message(message_t *message);

#endif //MESSAGE_H
