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
#include <fcntl.h>

#include "utils.h"
#include "context.h"
#include "pubsub.h"

typedef struct {
    // topic_node_t *db;
    // active_list_t *clients;
    database_t *db;
    int sock_udp;
    int sock_tcp;
    int epoll_fd;
    FILE *f;
} server_env_t;

bool handle_event(server_env_t *env, struct epoll_event ev) {
    int rs = 0;
    char buff[BUFFER_SIZE];

    if (ev.data.fd == STDIN_FILENO) {
        if (ev.events & (EPOLLHUP | EPOLLERR)) {
            return false;
        }
        // STDIN: command
        fgets(buff, BUFFER_SIZE, stdin);
        buff[strcspn(buff, "\n")] = 0;
        LOG("stdin: %s", buff);
        if (strcmp(buff, "exit") == 0) {
            // Perform exit
            return true;
        }
    } else if (ev.data.fd == env->sock_udp) {
        // New UDP connection incoming
        if (ev.events & EPOLLIN) {
            // Handle new connection
            LOG("NEW UDP CONNECTION");
            fprintf(env->f, "new udp connection\n");

            // Drain datagrams
            // while (1) {
            message_t *msg = (message_t *)calloc(1, sizeof(message_t));
            rs = recv_message(ev.data.fd, CONN_UDP, msg);
            // DIE(rs < 0, "Failed to receive message.");
            // if (rs < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            //     free(msg);
            //     break;
            // }
            DIE(rs < 0, "Failed to receive message.");

            char *s_msg = print_message(msg);
            LOG("%s", s_msg);
            fprintf(env->f, "%s\n", s_msg);

            // TODO: when passing message to tcp client, include source after the 2 bytes of length
            // TODO: if client disconnects, don't publish updates to it
            fprintf(env->f, "Publishing %s\n", msg->topic);
            publish(env->db, msg, env->f);
            free(msg);
            // }


        }
    } else if (ev.data.fd == env->sock_tcp) {
        // New TCP connection incoming
        if (ev.events & EPOLLIN) {
            // Handle new connection
            LOG("NEW TCP CONNECTION");
            fprintf(env->f, "new tcp connection\n");
            struct sockaddr_in conn_addr;
            socklen_t addr_len = sizeof(struct sockaddr_in);
            int conn_fd = accept(env->sock_tcp, (struct sockaddr *)&conn_addr, &addr_len);
            DIE(conn_fd < 0, "Failed to accept a TCP connection.");

            // Disable nagle
            const int opt = 1;
            rs = setsockopt(conn_fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(int));
            DIE(rs < 0, "Failed to disable Nagle.");



            // TODO: add connection to epoll
            // Create new context
            context_t *context = (context_t *)calloc(1, sizeof(context_t));
            context->type = CONN_TCP;
            context->sock = conn_fd;
            context->epoll_fd = env->epoll_fd;
            context->ip = conn_addr.sin_addr.s_addr;
            context->port = conn_addr.sin_port;

            // Read the ID immediatly
            // Establish ID connection
            char id[ID_SIZE];
            struct in_addr addr;
            addr.s_addr = conn_addr.sin_addr.s_addr;
            sprintf(id, "%s:%d", inet_ntoa(addr), ntohs(conn_addr.sin_port));
            // message_t *msg = (message_t *)calloc(1, sizeof(message_t));
            // rs = recv_message(conn_fd, CONN_TCP, msg);
            // DIE(rs < 0, "Failed to receive message.");
            // char *new_id = msg->payload;
            char new_id[CLIENT_ID_LEN + 1] = {0};
            rs = recv_tcp(context->sock, new_id, CLIENT_ID_LEN);
            DIE(rs < 0, "Failed to receive ID.");

            LOG("%s is actually %s", id, new_id);
            if (is_active_client(env->db, new_id)) {
                LOG("Client %s already connected.", new_id);
                fprintf(env->f, "Client %s already connected.\n", new_id);
                printf("Client %s already connected.\n", new_id);
                fflush(stdout);
                close(context->sock);
                // free(msg);
                free(context);
                return false;
            }
            fprintf(env->f, "New client %s connected from %s.\n", new_id, id);
            printf("New client %s connected from %s.\n", new_id, id);
            fflush(stdout);

            // Update context
            strcpy(context->id, new_id);
            connect_client(env->db, context);

            // Set non-blocking
            // fcntl(conn_fd, F_SETFL, fcntl(conn_fd, F_GETFL, 0) | O_NONBLOCK);
            // DIE(conn_fd < 0, "Failed to set nonblocking.");

            // Add it to epoll
            struct epoll_event conn_ev;
            conn_ev.events = EPOLLIN | EPOLLOUT;
            conn_ev.data.ptr = context;

            rs = epoll_ctl(env->epoll_fd, EPOLL_CTL_ADD, context->sock, &conn_ev);
            DIE(rs < 0, "Failed to add TCP socket to epoll.");

        }
    } else {
        context_t *context = (context_t *)ev.data.ptr;
        struct in_addr addr;
        addr.s_addr = context->ip;
        char id[ID_SIZE];
        sprintf(id, "%s:%d", inet_ntoa(addr), ntohs(context->port));
        if (strlen(context->id) > 0) {
            strcpy(id, context->id);
        }
        if (context->type == CONN_TCP) {

            if (ev.events & (EPOLLHUP | EPOLLERR | EPOLLRDHUP)) {
                LOG("%s disconnected unexpectedly.", id);
                fprintf(env->f, "Client %s disconnected.\n", id);
                printf("Client %s disconnected.\n", id);
                fflush(stdout);
                disconnect_client(env->db, context);
                rs = epoll_ctl(env->epoll_fd, EPOLL_CTL_DEL, context->sock, NULL);
                DIE(rs < 0, "Failed to remove TCP socket from epoll.");
                close(context->sock);
                return false;
            }
            if (ev.events & EPOLLIN) {
                LOG("TCP message from %s", id);
                message_t *msg = (message_t *)calloc(1, sizeof(message_t));
                rs = recv_message(context->sock, context->type, msg);
                LOG("rs=%d", rs);
                DIE(rs < 0, "Failed to receive message.");
                if (rs == 0) {
                    LOG("%s disconnected.", id);
                    fprintf(env->f, "Client %s disconnected.\n", id);
                    printf("Client %s disconnected.\n", id);
                    disconnect_client(env->db, context);
                    rs = epoll_ctl(env->epoll_fd, EPOLL_CTL_DEL, context->sock, NULL);
                    DIE(rs < 0, "Failed to remove TCP socket from epoll.");
                    close(context->sock);
                    free(msg);
                    return false;
                } else {
                    // TODO: check if ID is already connected
                    // if (strlen(context->id) == 0) {
                    //     // Establish ID connection
                    //     char *new_id = msg->payload;
                    //     LOG("%s is actually %s", id, new_id);
                    //     // if (is_active_client(env->clients, new_id)) {
                    //     //     LOG("Client %s already connected.", new_id);
                    //     //     printf("Client %s already connected.\n", new_id);
                    //     //     fflush(stdout);
                    //     //     close(context->sock);
                    //     //     free(msg);
                    //     //     return false;
                    //     // }
                    //     printf("New client %s connected from %s.\n", new_id, id);
                    //     fflush(stdout);
                    //     add_active_client(env->clients, new_id);
                    //     // Update context
                    //     strcpy(context->id, new_id);
                    //     struct epoll_event conn_ev;
                    //     conn_ev.events = EPOLLIN;
                    //     conn_ev.data.ptr = context;
                    //
                    //     rs = epoll_ctl(env->epoll_fd, EPOLL_CTL_MOD, context->sock, &conn_ev);
                    //     DIE(rs < 0, "Failed to update TCP socket.");
                    // } else {
                    int32_t sub = *((int32_t *)msg->payload);
                    if (sub) {
                        subscribe(get_client(env->db, context), msg->topic);
                        LOG("%s subscribed to %s", context->id, msg->topic);
                    } else {
                        // unsubscribe(env->db, msg->topic, context);
                        unsubscribe(get_client(env->db, context), msg->topic);
                        LOG(" %s unsubscribed from %s", context->id, msg->topic);
                    }

                    // TODO: process subscribe / unsubscribe requests
                    // }
                }
                free(msg);
            }
            if (ev.events & EPOLLOUT) {
                int sent = send(context->sock, context->send_buffer + context->send_buffer_pos, context->send_buffer_len, 0);
                if (sent > 0) {
                    context->send_buffer_pos += sent;
                    context->send_buffer_len -= sent;
                    fprintf(env->f, "Sent %d bytes to %s\n", sent, context->id);
                    if (context->send_buffer_len == 0) {
                        context->send_buffer_pos = 0;
                        struct epoll_event s_ev;
                        s_ev.events = EPOLLIN;
                        s_ev.data.ptr = context;
                        rs = epoll_ctl(env->epoll_fd, EPOLL_CTL_MOD, context->sock, &s_ev);
                        DIE(rs < 0, "Failed to switch conn to EPOLLIN");
                    }

                } else if (sent < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
                    DIE(true, "Failed to send message to client.");
                }
            }
        } else {
            LOG("UDP message from %s", id);
        }
    }

    return false;
}

int main(int argc, const char **argv) {
    DIE(argc < 2, "Not enough arguments.\nusage: ./server <PORT>");

    // Disable stdout buffering
    setvbuf(stdout, NULL, _IONBF, BUFSIZ);



    int rs = 0;
    uint16_t PORT = atoi(argv[1]);

    LOG("Starting server on port %d\n", PORT);

    server_env_t env;
    env.f = fopen("log.txt", "w");
    setvbuf(env.f, NULL, _IONBF, BUFSIZ);

    // Create UDP socket
    env.sock_udp = socket(AF_INET, SOCK_DGRAM, 0);
    DIE(env.sock_udp < 0, "Failed to create UDP socket.");

    // rs = fcntl(env.sock_udp, F_SETFL, O_NONBLOCK);
    // DIE(rs < 0, "Failed to set udp socket to nonblocking.");

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(PORT);

    rs = bind(env.sock_udp, (struct sockaddr *)&addr, sizeof(addr));
    DIE(rs < 0, "Failed to bind UDP socket.");

    // Create TCP socket
    env.sock_tcp = socket(AF_INET, SOCK_STREAM, 0);
    DIE(env.sock_tcp < 0, "Failed to create TCP socket.");

    int opt = 1;
    rs = setsockopt(env.sock_tcp, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(int));
    DIE(rs < 0, "Failed to set socket reusing.");

    rs = setsockopt(env.sock_tcp, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(int));
    DIE(rs < 0, "Failed to disable Nagle.");


    rs = bind(env.sock_tcp, (struct sockaddr *)&addr, sizeof(addr));
    DIE(rs < 0, "Failed to bind TCP socket.");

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

    // Create active clients list
    // env.clients = create_active_list();



    // Start poll loop
    struct epoll_event events[MAX_POLL];
    while (1) {
        rs = epoll_wait(env.epoll_fd, events, MAX_POLL, -1);
        DIE(rs < 0, "Failed to wait for epoll events.");
        bool should_close = false;
        for (int i = 0; i < rs; i++) {
            if (events[i].data.fd == env.sock_tcp) {
                should_close |= handle_event(&env, events[i]);
            }
        }

        for (int i = 0; i < rs; i++) {
            if (events[i].data.fd == env.sock_tcp) {
                continue;
            }
            should_close |= handle_event(&env, events[i]);
        }

        if (should_close) {
            break;
        }

    }

    close(env.sock_tcp);
    close(env.sock_udp);
    fclose(env.f);

}