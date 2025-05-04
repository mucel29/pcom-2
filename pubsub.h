#ifndef PUBSUB_H
#define PUBSUB_H

#include <stdio.h>
#include <stdbool.h>

#include "message.h"

#define INITIAL_TOPICS 10
#define INITIAL_CLIENTS 10

typedef struct {
    char id[CLIENT_ID_LEN + 1];
    context_t *ctx;
    char **topics;
    size_t topics_len;
    size_t topics_cap;
} client_t;

client_t *create_client(context_t *ctx);
void free_client(client_t *client);

void subscribe(client_t *client, char *topic);
void unsubscribe(client_t *client, char *topic);


bool is_connected(client_t *client);
bool is_subscribed(client_t *client, char *topic);

typedef struct {
    size_t connected;

    client_t **clients;
    size_t clients_len;
    size_t clients_cap;
} database_t;

database_t *create_database();
void free_database(database_t *db);

void connect_client(database_t *db, context_t *ctx);
void disconnect_client(database_t *db, context_t *ctx);

void close_server(database_t *db);

client_t *get_client(database_t *db, context_t *ctx);
bool is_active_client(database_t *db, char *id);

void publish(database_t *db, message_t *message);

#endif //PUBSUB_H
