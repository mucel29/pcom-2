#include "pubsub.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "utils.h"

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


void subscribe(client_t *client, char *topic) {
    if (client == NULL) {
        return;
    }

    // Resize if needed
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

bool match_topic(char *topic, char *query) {
    if (strlen(query) == 0) {
        // If both have reached the end
        return strlen(topic) == 0;
    }

    if (strlen(topic) == 0) {
        // If the topic finished but the query matches everything
        return strcmp(query, "*") == 0;
    }

    // Early check, if they match, there are no wildcards
    if (strcmp(topic, query) == 0) {
        return true;
    }

    // Extract the current topic & query part

    char t_part[TOPIC_SIZE];
    char q_part[TOPIC_SIZE];
    size_t t_len = strcspn(topic, "/");
    size_t q_len = strcspn(query, "/");
    strncpy(t_part, topic, t_len);
    strncpy(q_part, query, q_len);
    t_part[t_len] = 0;
    q_part[q_len] = 0;

    // Handle +
    if (strcmp(q_part, "+") == 0) {
        // Skip the subtopic & "+" and match the rest
        return match_topic(topic + t_len + 1, query + q_len + 1);
    }

    // Handle *
    if (strcmp(q_part, "*") == 0) {
        // If the extracted query part is the last, match everything
        if (query[q_len] == 0) {
            return true;
        }

        // Extract the next subquery
        char next_q_part[TOPIC_SIZE];
        size_t n_q_len = strcspn(query + q_len + 1, "/");

        strncpy(next_q_part, query + q_len + 1, n_q_len);
        next_q_part[n_q_len] = 0;

        // Extract the next subtopic
        char next_t_part[TOPIC_SIZE];
        size_t next_t_len = strcspn(topic + t_len + 1, "/");
        strncpy(next_t_part, topic + t_len + 1, next_t_len);
        next_t_part[next_t_len] = 0;

        if (strcmp(next_t_part, next_q_part) == 0) {
            // If the next subtopic & subquery match, skip current subtopic and "*"
            return match_topic(topic + t_len + 1, query + q_len + 1);
        } else if (topic[t_len + 1 + next_t_len] == 0) {
            // If the next subtopic is the last, the next subquery can't match that
            return false;
        }
        // Skip the subtopic, keep the "*" for further level matches
        return match_topic(topic + t_len + 1, query);
    }

    if (strcmp(t_part, q_part) == 0) {
        // If both are the last subtopics
        if (topic[t_len] == 0 && query[q_len] == 0) return true;
        // If only one is the last subtopic
        if (topic[t_len] == 0 || query[q_len] == 0) return false;

        // Match the rest of the topic & query
        return match_topic(topic + t_len + 1, query + q_len + 1);
    }

    return false;
}

bool is_subscribed(client_t *client, char *topic) {
    if (client == NULL) {
        return false;
    }

    for (int i = 0; i < client->topics_len; i++) {
        if (match_topic(topic, client->topics[i])) {
            return true;
        }
    }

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

    // Resize if needed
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

    // Try to find client to set new context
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

    // Find client, set context to NULL
    for (int i = 0; i < db->clients_len; i++) {
        if (strcmp(db->clients[i]->id, ctx->id) == 0) {
            db->clients[i]->ctx = NULL;
            db->connected--;
            return;
        }
    }
}

void close_server(database_t *db) {
    if (db == NULL) {
        return;
    }

    // Close each socket, free context
    for (int i = 0; i < db->clients_len; i++) {
        if (db->clients[i]->ctx != NULL) {
            close(db->clients[i]->ctx->sock);
            free(db->clients[i]->ctx);
        }
    }

    // Free db
    free_database(db);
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

    // Should never reach here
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

void publish(database_t *db, message_t *message) {
    if (db == NULL) {
        return;
    }

    if (db->connected == 0) {
        return;
    }

    for (int i = 0; i < db->clients_len; i++) {
        if (is_connected(db->clients[i]) && is_subscribed(db->clients[i], message->topic)) {
            ssize_t rs = send_message(db->clients[i]->ctx->sock, CONN_TCP, message);
            DIE(rs < 0, "Could not send message to %s", db->clients[i]->id);
        }
    }

}