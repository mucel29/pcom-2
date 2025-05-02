#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>

#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <fcntl.h>

#include "utils.h"
#include "context.h"
#include "message.h"

int main(int argc, const char **argv) {
    // Disable stdout buffering
    setvbuf(stdout, NULL, _IONBF, BUFSIZ);

    int rs = 0;
    uint16_t PORT = atoi(argv[1]);

    LOG("Starting server on port %d\n", PORT);

    // Create UDP socket
    int sock_udp = socket(AF_INET, SOCK_DGRAM, 0);
    DIE(sock_udp < 0, "Failed to create UDP socket.");

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(PORT);

    rs = bind(sock_udp, (struct sockaddr *)&addr, sizeof(addr));
    DIE(rs < 0, "Failed to bind UDP socket.");

    // Create TCP socket
    int sock_tcp = socket(AF_INET, SOCK_STREAM, 0);
    DIE(sock_tcp < 0, "Failed to create TCP socket.");

    rs = bind(sock_tcp, (struct sockaddr *)&addr, sizeof(addr));
    DIE(rs < 0, "Failed to bind TCP socket.");

    // Backlog = 5
    rs = listen(sock_tcp, 5);
    DIE(rs < 0, "Failed to listen on TCP socket.");

    // epoll
    struct epoll_event ev;
    int epoll_fd = epoll_create(MAX_POLL);
    DIE(epoll_fd < 0, "Failed to create epoll fd");


    // Add STDIN to epoll
    ev.events = EPOLLIN;
    ev.data.fd = STDIN_FILENO;
    rs = epoll_ctl(epoll_fd, EPOLL_CTL_ADD, STDIN_FILENO, &ev);
    DIE(rs < 0, "Failed to add stdin to epoll.");

    // Add UDP socket to epoll
    ev.events = EPOLLIN;
    ev.data.fd = sock_udp;
    rs = epoll_ctl(epoll_fd, EPOLL_CTL_ADD, sock_udp, &ev);
    DIE(rs < 0, "Failed to add UDP socket to epoll.");

    // Add TCP socket to epoll
    ev.events = EPOLLIN;
    ev.data.fd = sock_tcp;
    rs = epoll_ctl(epoll_fd, EPOLL_CTL_ADD, sock_tcp, &ev);
    DIE(rs < 0, "Failed to add tcp socket to epoll.");

    // Start poll loop
    while (1) {
        rs = epoll_wait(epoll_fd, &ev, 1, -1);
        DIE(rs < 0, "Failed to wait for epoll events.");
        char buff[BUFFER_SIZE];

        if (ev.data.fd == STDIN_FILENO) {
            if (ev.events & (EPOLLHUP | EPOLLERR)) continue;
            // STDIN: command
            fgets(buff, BUFFER_SIZE, stdin);
            buff[strcspn(buff, "\n")] = 0;
            LOG("stdin: %s", buff);
            if (strcmp(buff, "exit") == 0) {
                // Perform exit
                break;
            }
        } else if (ev.data.fd == sock_udp) {
            // New UDP connection incoming
            if (ev.events & EPOLLIN) {
                // Handle new connection
                LOG("NEW UDP CONNECTION");

            }
        } else if (ev.data.fd == sock_tcp) {
            // New TCP connection incoming
            if (ev.events & EPOLLIN) {
                // Handle new connection
                LOG("NEW TCP CONNECTION");
                struct sockaddr_in conn_addr;
                socklen_t addr_len = sizeof(struct sockaddr_in);
                int conn_fd = accept(sock_tcp, (struct sockaddr *)&conn_addr, &addr_len);
                DIE(conn_fd < 0, "Failed to accept a TCP connection.");

                // Set non-blocking
                fcntl(conn_fd, F_SETFL, fcntl(conn_fd, F_GETFL, 0) | O_NONBLOCK);
                DIE(conn_fd < 0, "Failed to set nonblocking.");

                // TODO: add connection to epoll
                // Create new context
                context_t *context = (context_t *)calloc(1, sizeof(context_t));
                context->type = CONN_TCP;
                context->sock = conn_fd;
                context->ip = conn_addr.sin_addr.s_addr;
                context->port = conn_addr.sin_port;

                // Add it to epoll
                struct epoll_event conn_ev;
                conn_ev.events = EPOLLIN;
                conn_ev.data.ptr = context;

                rs = epoll_ctl(epoll_fd, EPOLL_CTL_ADD, context->sock, &conn_ev);
                DIE(rs < 0, "Failed to add TCP socket to epoll.");

            }
        } else {
            // TODO: distinguish between UDP and TCP clients
            // TODO: maybe create a context which stores the connection info?
            context_t *context = (context_t *)ev.data.ptr;
            struct in_addr addr;
            addr.s_addr = context->ip;
            char id[ID_SIZE];
            sprintf(id, "%s:%d", inet_ntoa(addr), ntohs(context->port));
            if (strlen(context->id) > 0) {
                strcpy(id, context->id);
            }
            if (context->type == CONN_TCP) {

                LOG("TCP message from %s", id);
                message_t *msg = (message_t *)calloc(1, sizeof(message_t));
                rs = recv_message(context->sock, context->type, msg);
                LOG("rs=%d", rs);
                DIE(rs < 0, "Failed to receive message.");
                if (rs == 0) {
                    LOG("%s disconnected.", id);
                    printf("Client %s disconnected.\n", id);
                    rs = epoll_ctl(epoll_fd, EPOLL_CTL_DEL, context->sock, NULL);
                    DIE(rs < 0, "Failed to remove TCP socket from epoll.");
                    close(context->sock);
                } else {
                    // TODO: check if ID is already connected
                    if (strlen(context->id) == 0) {
                        // Establish ID connection
                        char *new_id = msg->payload;
                        LOG("%s is actually %s", id, new_id);
                        printf("New client %s connected from %s.\n", new_id, id);
                        // Update context
                        strcpy(context->id, new_id);
                        struct epoll_event conn_ev;
                        conn_ev.events = EPOLLIN;
                        conn_ev.data.ptr = context;

                        rs = epoll_ctl(epoll_fd, EPOLL_CTL_MOD, context->sock, &conn_ev);
                        DIE(rs < 0, "Failed to update TCP socket.");
                    } else {
                        // TODO: process subscribe / unsubscribe requests
                    }
                }
                // TODO: do a recv loop
            } else {
                LOG("UDP message from %s", id);
            }
            // TODO: disable nagle
        }

    }

}