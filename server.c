#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>

#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>

#include "utils.h"
#include "context.h"
#include "pubsub.h"

typedef struct {
    database_t *db;
    int sock_udp;
    int sock_tcp;
    int epoll_fd;
} server_env_t;

void handle_connect(const server_env_t *env) {
    ssize_t rs = 0;

    // Open new socket for the client
    struct sockaddr_in conn_addr;
    socklen_t addr_len = sizeof(struct sockaddr_in);
    const int conn_fd = accept(env->sock_tcp, (struct sockaddr *)&conn_addr, &addr_len);
    DIE(conn_fd < 0, "Failed to accept a TCP connection.");

    // Disable nagle
    const int opt = 1;
    rs = setsockopt(conn_fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(int));
    DIE(rs < 0, "Failed to disable Nagle.");


    // Create new context
    context_t *context = (context_t *)calloc(1, sizeof(context_t));
    context->type = CONN_TCP;
    context->sock = conn_fd;
    context->ip = conn_addr.sin_addr.s_addr;
    context->port = conn_addr.sin_port;

    // Establish ID connection

    // This contains the incoming address:port
    char id[2 * CLIENT_ID_LEN];
    struct in_addr addr;
    addr.s_addr = conn_addr.sin_addr.s_addr;
    sprintf(id, "%s:%d", inet_ntoa(addr), ntohs(conn_addr.sin_port));

    // This reads the provided id
    char new_id[CLIENT_ID_LEN + 1] = {0};
    rs = recv_tcp(context->sock, new_id, CLIENT_ID_LEN);
    DIE(rs < 0, "Failed to receive ID.");

    // Check if anyone is using this id
    if (is_active_client(env->db, new_id)) {
        printf("Client %s already connected.\n", new_id);
        close(context->sock);
        free(context);
        return;
    }
    printf("New client %s connected from %s.\n", new_id, id);

    // Update context
    strcpy(context->id, new_id);

    // Mark client as connected in database
    connect_client(env->db, context);

    // Add it to epoll
    struct epoll_event conn_ev;
    conn_ev.events = EPOLLIN;
    conn_ev.data.ptr = context;

    // Add new connection to epoll
    rs = epoll_ctl(env->epoll_fd, EPOLL_CTL_ADD, context->sock, &conn_ev);
    DIE(rs < 0, "Failed to add TCP socket to epoll.");
}

void handle_disconnect(const server_env_t *env, context_t *context) {
    printf("Client %s disconnected.\n", context->id);

    // Mark client as not connected inside db
    disconnect_client(env->db, context);

    // Remove socket from epoll
    int rs = epoll_ctl(env->epoll_fd, EPOLL_CTL_DEL, context->sock, NULL);
    DIE(rs < 0, "Failed to remove TCP socket from epoll.");

    close(context->sock);
    free(context);
}

// The bool tells the main loop if the server should close
// On a return value of true
bool handle_event(const server_env_t *env, struct epoll_event ev) {
    ssize_t rs = 0;

    if (ev.data.fd == STDIN_FILENO) {
        // Error event, ignore
        if (ev.events & (EPOLLHUP | EPOLLERR)) {
            return false;
        }

        // STDIN: command

        // Read from stdin
        char buff[BUFFER_SIZE];
        fgets(buff, BUFFER_SIZE, stdin);
        buff[strcspn(buff, "\n")] = 0;

        // Check for exit
        if (strcmp(buff, "exit") == 0) {
            return true;
        }

    } else if (ev.data.fd == env->sock_udp) {
        // New UDP connection incoming
        if (ev.events & EPOLLIN) {
            // Read message from UDP publisher
            message_t *msg = (message_t *)calloc(1, sizeof(message_t));
            rs = recv_message(ev.data.fd, CONN_UDP, msg);
            DIE(rs < 0, "Failed to receive message.");

            // Publish the topic update
            publish(env->db, msg);
            free(msg);

        }
    } else if (ev.data.fd == env->sock_tcp) {
        // New TCP connection incoming
        if (ev.events & EPOLLIN) {
            // Handle new connection
            handle_connect(env);
        }
    } else {
        // Incoming message from another socket
        context_t *context = (context_t *)ev.data.ptr;
        if (context->type == CONN_TCP) {
            // Connection is TCP, message from client

            // Handle sudden crash of the client
            if (ev.events & (EPOLLHUP | EPOLLERR | EPOLLRDHUP)) {
                handle_disconnect(env, context);
                return false;
            }

            // Handle message
            if (ev.events & EPOLLIN) {
                message_t *msg = (message_t *)calloc(1, sizeof(message_t));
                rs = recv_message(context->sock, context->type, msg);
                DIE(rs < 0, "Failed to receive message.");

                // Socket closed
                if (rs == 0) {
                    handle_disconnect(env, context);
                    free(msg);
                    return false;
                }

                // rs > 0, message incoming

                // Only message the client can send is to
                // Subscribe / unsubscribe
                const int32_t sub = *((int32_t *)msg->payload);
                if (sub) {
                    subscribe(get_client(env->db, context), msg->topic);
                } else {
                    unsubscribe(get_client(env->db, context), msg->topic);
                }

                free(msg);
            }
        }
    }

    return false;
}

int main(const int argc, const char **argv) {
    DIE(argc < 2, "Not enough arguments.\nusage: ./server <PORT>");

    // Disable stdout buffering
    setvbuf(stdout, NULL, _IONBF, BUFSIZ);

    ssize_t rs = 0;
    char *end_arg;
    const uint16_t PORT = strtol(argv[1], &end_arg, 10);
    DIE(*end_arg != 0, "Invalid port number");

    // Create environment to pass to functions that need it
    // This is to avoid the use of global variables
    server_env_t env;

    // Create UDP socket
    env.sock_udp = socket(AF_INET, SOCK_DGRAM, 0);
    DIE(env.sock_udp < 0, "Failed to create UDP socket.");

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(PORT);

    // Bind UDP socket
    rs = bind(env.sock_udp, (struct sockaddr *)&addr, sizeof(addr));
    DIE(rs < 0, "Failed to bind UDP socket.");

    // Create TCP socket
    env.sock_tcp = socket(AF_INET, SOCK_STREAM, 0);
    DIE(env.sock_tcp < 0, "Failed to create TCP socket.");

    // Set tcp socket options
    const int opt = 1;

    // Enable address reusing
    // kernel might keep the address / port open some time after close
    rs = setsockopt(env.sock_tcp, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(int));
    DIE(rs < 0, "Failed to set socket reusing.");

    // Disable Nagle
    rs = setsockopt(env.sock_tcp, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(int));
    DIE(rs < 0, "Failed to disable Nagle.");

    // Bind tcp socket
    rs = bind(env.sock_tcp, (struct sockaddr *)&addr, sizeof(addr));
    DIE(rs < 0, "Failed to bind TCP socket.");

    // Listen on tcp socket
    // Backlog = 5
    rs = listen(env.sock_tcp, 5);
    DIE(rs < 0, "Failed to listen on TCP socket.");

    // epoll
    struct epoll_event ev;
    env.epoll_fd = epoll_create(MAX_POLL);
    DIE(env.epoll_fd < 0, "Failed to create epoll fd");

    // Add STDIN to epoll
    ev.events = EPOLLIN;
    ev.data.fd = STDIN_FILENO;
    rs = epoll_ctl(env.epoll_fd, EPOLL_CTL_ADD, STDIN_FILENO, &ev);
    DIE(rs < 0, "Failed to add stdin to epoll.");

    // Add UDP socket to epoll
    ev.events = EPOLLIN;
    ev.data.fd = env.sock_udp;
    rs = epoll_ctl(env.epoll_fd, EPOLL_CTL_ADD, env.sock_udp, &ev);
    DIE(rs < 0, "Failed to add UDP socket to epoll.");

    // Add TCP socket to epoll
    ev.events = EPOLLIN;
    ev.data.fd = env.sock_tcp;
    rs = epoll_ctl(env.epoll_fd, EPOLL_CTL_ADD, env.sock_tcp, &ev);
    DIE(rs < 0, "Failed to add tcp socket to epoll.");


    // Create pubsub database
    env.db = create_database();

    // Start poll loop
    while (1) {
        struct epoll_event events[MAX_POLL];
        rs = epoll_wait(env.epoll_fd, events, MAX_POLL, -1);
        DIE(rs < 0, "Failed to wait for epoll events.");

        bool should_close = false;
        for (int i = 0; i < rs; i++) {
            should_close |= handle_event(&env, events[i]);
        }

        if (should_close) {
            break;
        }

    }

    // Close all subscriber connections
    // Also free database
    close_server(env.db);

    // Close listen sockets
    close(env.sock_tcp);
    close(env.sock_udp);
}