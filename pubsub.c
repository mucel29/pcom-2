#include "pubsub.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "utils.h"

//topic_node_t *create_topic_node(char *part) {
//    topic_node_t *node = (topic_node_t *)calloc(1, sizeof(topic_node_t));
//
//    strcpy(node->part, part);
//
//    node->children = (topic_node_t **)calloc(INITIAL_TOPICS, sizeof(topic_node_t*));
//    node->children_len = 0;
//    node->children_cap = INITIAL_TOPICS;
//
//
//    node->subscribers = (context_t **)calloc(INITIAL_CLIENTS, sizeof(context_t*));
//    node->subscribers_len = 0;
//    node->subscribers_cap = INITIAL_CLIENTS;
//
//    return node;
//}
//
//topic_node_t *find_topic(topic_node_t *root, char *topic) {
//    LOG("%s", topic);
//    if (root == NULL) {
//        LOG("root is null"); // subscribe topic_a
//        return NULL;
//    }
//    LOG("%p", root);
//
//    // Get first topic part
//    char part[TOPIC_SIZE];
//    size_t part_len = strcspn(topic, "/");
//    strncpy(part, topic, part_len);
//    part[part_len] = 0;
//    LOG("part: %s", part);
//
//    if (strcmp(root->part, part) == 0) {
//        return root;
//    }
//
//    // TODO: handle wildcards?
//
//    // Look into the children
//    for (int i = 0; i < root->children_len; i++) {
//        if (strcmp(root->children[i]->part, part) == 0) {
//            LOG("found topic part %s", part);
//            return find_topic(root->children[i] , topic + part_len + 1);
//        }
//    }
//
//    // Part not found through the children
//    // Add new entry
//    LOG("Topic %s not found, adding it", topic);
//    return add_topic(root, topic);
//}
//
//topic_node_t *add_topic(topic_node_t *root, char *topic) {
//    LOG("%p", topic);
//    if (strlen(topic) == 0) {
//        LOG("topic is null, returning root");
//        LOG("root: %s", root->part);
//        return root;
//    }
//
//    if (root == NULL) {
//        LOG("root is null");
//        return NULL;
//    }
//
//    // Get first topic part
//    char part[TOPIC_SIZE];
//    size_t part_len = strcspn(topic, "/");
//    strncpy(part, topic, part_len);
//    part[part_len] = 0;
//
//    // We know that there's not part in root
//
//    // Check if children needs resizing
//    if (root->children_len + 1 >= root->children_cap) {
//        // Resize children
//        root->children_cap += INITIAL_TOPICS;
//        root->children = (topic_node_t **)realloc(root->children, root->children_cap * sizeof(topic_node_t*));
//    }
//
//    root->children[root->children_len++] = create_topic_node(part);
//    LOG("created: %s/%s", root->part, part);
//
//    return add_topic(root->children[root->children_len - 1], topic + part_len + 1);
//}
//
//void free_topic(topic_node_t *node) {
//    if (node == NULL) {
//        return;
//    }
//
//    for (int i = 0; i < node->children_len; i++) {
//        free_topic(node->children[i]);
//    }
//    free(node->children);
//
//    // Don't free contexts
//    free(node->subscribers);
//
//    free(node);
//}
//
//
//
//void subscribe(topic_node_t *root, char *topic, context_t *client) {
//    // TODO: mark somehow the wildcards to add clients when a new topic appears
//    topic_node_t *node = find_topic(root, topic);
//    DIE(node == NULL, "Could not find topic");
//    LOG("node: %s", node->part);
//
//    for (int i = 0; i < node->subscribers_len; i++) {
//        if (strcmp(node->subscribers[i]->id, client->id) == 0) {
//            // Already subscribed, update ctx pointer, might be from old connection
//            node->subscribers[i] = client;
//            return;
//        }
//    }
//
//    // Check if subscribers needs resizing
//    if (node->subscribers_len + 1 >= node->subscribers_cap) {
//        node->subscribers_cap += INITIAL_CLIENTS;
//        node->subscribers = (context_t **)realloc(node->subscribers, node->subscribers_cap * sizeof(context_t*));
//    }
//
//    node->subscribers[node->subscribers_len++] = client;
//}
//
//void unsubscribe(topic_node_t *root, char *topic, context_t *client) {
//    topic_node_t *node = find_topic(root, topic);
//    DIE(node == NULL, "Could not find topic");
//    LOG("node: %s", node->part);
//
//    for (int i = 0; i < node->subscribers_len; i++) {
//        if (strcmp(node->subscribers[i]->id, client->id) == 0) {
//            memmove(node->subscribers + i, node->subscribers + i + 1, (node->subscribers_len - i - 1) * sizeof(context_t *));
//            node->subscribers_len--;
//            return;
//        }
//    }
//
//    LOG("Client %s is not subscribed to %s", client->id, topic);
//}
//
//void publish(topic_node_t *root, active_list_t* clients, message_t *message) {
//    topic_node_t *node = find_topic(root, message->topic);
//    DIE(node == NULL, "Could not find topic");
//    LOG("node: %s", node->part);
//
//    for (int i = 0; i < node->subscribers_len; i++) {
//        context_t *client = node->subscribers[i];
//        LOG("%s is subscribed to %s", client->id, message->topic);
//        if (is_active_client(clients, client->id)) {
//            int rs = send_message(client->sock, CONN_TCP, message);
//            DIE(rs < 0, "Could not send message to %s", client->id);
//            LOG("%s update sent to %s", message->topic, client->id);
//        } else {
//            LOG("%s is not currently connected.", client->id);
//        }
//
//    }
//}
//active_list_t *create_active_list() {
//    active_list_t *clients = (active_list_t *)calloc(1, sizeof(active_list_t));
//    clients->active_clients_len = 0;
//    clients->active_clients_cap = INITIAL_CLIENTS;
//    clients->active_clients = (char **)calloc(clients->active_clients_cap, sizeof(char *));
//
//    return clients;
//}
//
//void add_active_client(active_list_t *clients, char *client) {
//    if (clients == NULL) {
//        return;
//    }
//    if (clients->active_clients_len + 1 >= clients->active_clients_cap) {
//        clients->active_clients_cap += INITIAL_CLIENTS;
//    }
//
//    clients->active_clients[clients->active_clients_len] = (char *)calloc(CLIENT_ID_LEN, sizeof(char));
//    strcpy(clients->active_clients[clients->active_clients_len], client);
//    clients->active_clients_len++;
//}
//
//void remove_active_client(active_list_t *clients, char *client) {
//    if (clients == NULL) {
//        return;
//    }
//    for (int i = 0; i < clients->active_clients_len; i++) {
//        if (strcmp(clients->active_clients[i], client) == 0) {
//            free(clients->active_clients[i]);
//            memmove(clients->active_clients + i, clients->active_clients + i + 1, (clients->active_clients_len - i - 1) * sizeof(char *));
//            clients->active_clients_len--;
//            return;
//        }
//    }
//}
//
//bool is_active_client(active_list_t *clients, char *client) {
//    if (clients == NULL) {
//        return false;
//    }
//    for (int i = 0; i < clients->active_clients_len; i++) {
//        if (strcmp(clients->active_clients[i], client) == 0) {
//            return true;
//        }
//    }
//    return false;
//}
//
//void free_active_list(active_list_t *clients) {
//    for (int i = 0; i < clients->active_clients_len; i++) {
//        free(clients->active_clients[i]);
//    }
//    free(clients->active_clients);
//}

client_t *create_client(context_t *ctx) {
    client_t *client = (client_t *)calloc(1, sizeof(client_t));
    strcpy(client->id, ctx->id);
    client->ctx = ctx;
    client->topics_len = 0;
    client->topics_cap = INITIAL_TOPICS;
    client->topics = (char **)calloc(INITIAL_TOPICS, sizeof(char *));

    return client;
}

void free_client(client_t *client) {
    if (client == NULL) {
        return;
    }
    for (int i = 0; i < client->topics_len; i++) {
        free(client->topics[i]);
    }
    free(client->topics);

    free(client);
}

void update_client_context(client_t *client, context_t *ctx) {
    if (client == NULL) {
        return;
    }
    client->ctx = ctx;
}

void subscribe(client_t *client, char *topic) {
    if (client == NULL) {
        return;
    }
    if (client->topics_len + 1 >= client->topics_cap) {
        client->topics_cap += INITIAL_TOPICS;
        client->topics = (char **)realloc(client->topics, client->topics_cap * sizeof(char *));
    }

    client->topics[client->topics_len] = (char *)calloc(strlen(topic) + 1, sizeof(char));
    strcpy(client->topics[client->topics_len], topic);
    client->topics_len++;
}

void unsubscribe(client_t *client, char *topic) {
    if (client == NULL) {
        return;
    }
    for (int i = 0; i < client->topics_len; i++) {
        if (strcmp(client->topics[i], topic) == 0) {
            free(client->topics[i]);
            memmove(client->topics + i, client->topics + i + 1, (client->topics_len - 1 - i) * sizeof(char *));
            client->topics_len--;
            return;
        }
    }
}

bool is_connected(client_t *client) {
    if (client == NULL) {
        return false;
    }
    return client->ctx != NULL;
}

bool match_topic(char *topic, char *query, FILE *f) {
    fprintf(f, "[match_topic] %s - %s\n", topic, query);
    if (strlen(query) == 0) {
        if (strlen(topic) == 0) {
            return true;
        }
        return false;
    }
    if (strlen(topic) == 0) {
        if (strcmp(query, "*") == 0 || strcmp(query, "+") == 0) {
            return true;
        }
        return false;
    }

    fprintf(f, "[m1]\n");

    char t_part[TOPIC_SIZE];
    char q_part[TOPIC_SIZE];
    size_t t_len = strcspn(topic, "/");
    size_t q_len = strcspn(query, "/");

    strncpy(t_part, topic, t_len);
    strncpy(q_part, query, q_len);
    t_part[t_len] = 0;
    q_part[q_len] = 0;

    fprintf(f, "[m2] %s - %s\n", t_part, q_part);


    if (strcmp(q_part, "+") == 0) {
        if (topic[t_len] == 0) return false;
        return match_topic(topic + t_len + 1, query + q_len + 1, f);
    }
    if (strcmp(q_part, "*") == 0) {
        if (query[q_len] == 0) return true;
        if (topic[t_len] == 0) return false;

        char next_q_part[TOPIC_SIZE];
        size_t n_q_len = strcspn(query + q_len + 1, "/");
        if (n_q_len == 0) {
            return true;
        }
        strncpy(next_q_part, query + q_len + 1, n_q_len);
        next_q_part[n_q_len] = 0;

        char next_t_part[TOPIC_SIZE];
        size_t next_t_len = strcspn(topic + t_len + 1, "/");
        if (next_t_len == 0) {
            return false;
        }
        strncpy(next_t_part, topic + t_len + 1, next_t_len);
        next_t_part[next_t_len] = 0;
        if (strcmp(next_t_part, next_q_part) == 0) {
            return match_topic(topic + t_len + 1, query + q_len + 1, f);
        }
        return match_topic(topic + t_len + 1, query, f);
    }
    fprintf(f, "[m3]\n");

    if (strcmp(t_part, q_part) == 0) {
        if (topic[t_len] == 0 && query[q_len] == 0) return true;
        if (topic[t_len] == 0 || query[q_len] == 0) return false;
        return match_topic(topic + t_len + 1, query + q_len + 1, f);
    }
    fprintf(f, "[m4]\n");

    return false;
}

bool is_subscribed(client_t *client, char *topic, FILE *f) {
    if (client == NULL) {
        return false;
    }
    for (int i = 0; i < client->topics_len; i++) {
        LOG("Topic: %s, Query: %s", topic, client->topics[i]);
        fprintf(f, "Topic: %s, Query: %s\n", topic, client->topics[i]);

        bool x = match_topic(topic, client->topics[i], f);
        fprintf(f, "X = %d\n", x);
        if (x) {
            LOG("[MATCH] Topic: %s, Query: %s", topic, client->topics[i]);
            fprintf(f, "[MATCH] Topic: %s, Query: %s\n", topic, client->topics[i]);
            return true;
        }
    }
    fprintf(f, "[faaaaaaaaaalse]\n");
    return false;
}

database_t *create_database() {
    database_t *db = (database_t *)calloc(1, sizeof(database_t));
    db->connected = 0;
    db->clients_len = 0;
    db->clients_cap = INITIAL_CLIENTS;
    db->clients = (client_t **)calloc(INITIAL_CLIENTS, sizeof(client_t *));

    return db;
}

void free_database(database_t *db) {
    if (db == NULL) {
        return;
    }
    for (int i = 0; i < db->clients_len; i++) {
        free_client(db->clients[i]);
    }
    free(db->clients);
}

void add_client(database_t *db, client_t *client) {
    if (db == NULL) {
        return;
    }
    if (db->clients_len + 1 >= db->clients_cap) {
        db->clients_cap += INITIAL_CLIENTS;
        db->clients = (client_t **)realloc(db->clients, db->clients_cap * sizeof(client_t *));
    }

    db->clients[db->clients_len] = client;
    db->clients_len++;
    db->connected++;
}

void connect_client(database_t *db, context_t *ctx) {
    if (db == NULL) {
        return;
    }
    LOG("Connecting %s", ctx->id);
    for (int i = 0; i < db->clients_len; i++) {
        if (strcmp(db->clients[i]->id, ctx->id) == 0) {
            db->clients[i]->ctx = ctx;
            db->connected++;
            return;
        }
    }

    // Client not found, add it
    client_t *client = create_client(ctx);
    add_client(db, client);
}

void disconnect_client(database_t *db, context_t *ctx) {
    if (db == NULL) {
        return;
    }

    for (int i = 0; i < db->clients_len; i++) {
        if (strcmp(db->clients[i]->id, ctx->id) == 0) {
            db->clients[i]->ctx = NULL;
            db->connected--;
            return;
        }
    }
}

client_t *get_client(database_t *db, context_t *ctx) {
    if (db == NULL) {
        return NULL;
    }

    for (int i = 0; i < db->clients_len; i++) {
        if (strcmp(db->clients[i]->id, ctx->id) == 0) {
            return db->clients[i];
        }
    }

    return NULL;
}


bool is_active_client(database_t *db, char *id) {
    if (db == NULL) {
        return false;
    }

    for (int i = 0; i < db->clients_len; i++) {
        if (strcmp(db->clients[i]->id, id) == 0) {
            return db->clients[i]->ctx != NULL;
        }
    }

    return false;
}

void publish(database_t *db, message_t *message, FILE *f) {
    if (db == NULL) {
        return;
    }
    LOG("Connected: %lu", db->connected);
    if (db->connected == 0) {
        return;
    }
    fprintf(f, "topic: %s\n", message->topic);
    for (int i = 0; i < db->clients_len; i++) {
        LOG("Client: %s [%s]", db->clients[i]->id, is_connected(db->clients[i]) ? "CONNECTED" : "DISCONNECTED");
        fprintf(f, "Client: %s [%s]\n", db->clients[i]->id, is_connected(db->clients[i]) ? "CONNECTED" : "DISCONNECTED");
        for (int j = 0; j < db->clients[i]->topics_len; j++) {
            fprintf(f, "%s\n", db->clients[i]->topics[j]);
        }
        if (is_connected(db->clients[i]) && is_subscribed(db->clients[i], message->topic, f)) {
            fprintf(f, "Sending %s update to %s\n", message->topic, db->clients[i]->id);
            int rs = send_message(db->clients[i]->ctx->sock, db->clients[i]->ctx, CONN_TCP, message);
            DIE(rs < 0, "Could not send message to %s", db->clients[i]->id);
            LOG("%s update sent to %s", message->topic, db->clients[i]->id);
        }
    }

}