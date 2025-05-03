#ifndef PUBSUB_H
#define PUBSUB_H

#include <stdio.h>
#include <stddef.h>
#include <stdbool.h>

#include "message.h"

#define INITIAL_TOPICS 10
#define INITIAL_CLIENTS 10
#define CLIENT_ID_LEN 11

// typedef struct topic_node {
//
//     char part[TOPIC_SIZE];
//     struct topic_node **children;
//     size_t children_len;
//     size_t children_cap;
//
//     context_t **subscribers;
//     size_t subscribers_len;
//     size_t subscribers_cap;
// } topic_node_t;
//
// topic_node_t *create_topic_node(char *part);
//
// topic_node_t *add_topic(topic_node_t *root, char *topic);
// topic_node_t *find_topic(topic_node_t *root, char *topic);
// void free_topic(topic_node_t *node);
//
// void subscribe(topic_node_t *root, char *topic, context_t *client);
// void unsubscribe(topic_node_t *root, char *topic, context_t *client);
//
// typedef struct {
//     char **active_clients;
//     size_t active_clients_len;
//     size_t active_clients_cap;
// } active_list_t;
//
// void publish(topic_node_t *root, active_list_t* clients, message_t *message);
//
//
//
// active_list_t *create_active_list();
// void add_active_client(active_list_t *clients, char *client);
// void remove_active_client(active_list_t *clients, char *client);
// bool is_active_client(active_list_t *clients, char *client);
// void free_active_list(active_list_t *clients);

typedef struct {
    char id[CLIENT_ID_LEN + 1];
    context_t *ctx;
    char **topics;
    size_t topics_len;
    size_t topics_cap;
} client_t;

client_t *create_client(context_t *ctx);
void free_client(client_t *client);

void update_client_context(client_t *client, context_t *ctx);
void subscribe(client_t *client, char *topic);
void unsubscribe(client_t *client, char *topic);


bool is_connected(client_t *client);
// bool is_subscribed(client_t *client, char *topic);
bool is_subscribed(client_t *client, char *topic, FILE *f);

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

client_t *get_client(database_t *db, context_t *ctx);
bool is_active_client(database_t *db, char *id);

void publish(database_t *db, message_t *message, FILE *f);

#endif //PUBSUB_H
