#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>

#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/epoll.h>

#include "utils.h"
#include "message.h"

int main(int argc, const char **argv) {
    // Disable stdout buffering
    setvbuf(stdout, NULL, _IONBF, BUFSIZ);

    int rc = 0;

    DIE(argc < 4, "Not enough arguments.\nusage: ./subscriber <ID_CLIENT> <IP_SERVER> <PORT_SERVER>");

    const char *client_id = argv[1];
    const char *server_ip_hr = argv[2];

    struct in_addr server_ip;
    rc = inet_pton(AF_INET, server_ip_hr, &server_ip.s_addr);
    DIE(rc < 0, "Failed to parse IP address.");

    uint16_t server_port = atoi(argv[3]);

    // Create socket and connect to server

    LOG("%s connecting to %s:%d\n", client_id, server_ip_hr, server_port);

    int sock = socket(AF_INET, SOCK_STREAM, 0);
    DIE(sock < 0, "Failed to create socket");

    struct sockaddr_in server;
    memset(&server, 0, sizeof(server));
    server.sin_family = AF_INET;
    server.sin_port = htons(server_port);
    server.sin_addr = server_ip;

    rc = connect(sock, (struct sockaddr *)&server, sizeof(server));
    DIE(rc < 0, "Failed to connect to server.");
    LOG("Connected to %s:%d\n", server_ip_hr, server_port);

    // epoll
    struct epoll_event ev;
    int epoll_fd = epoll_create(2);
    DIE(epoll_fd < 0, "Failed to create epoll fd");


    // Add STDIN to epoll
    ev.events = EPOLLIN;
    ev.data.fd = STDIN_FILENO;
    rc = epoll_ctl(epoll_fd, EPOLL_CTL_ADD, STDIN_FILENO, &ev);
    DIE(rc < 0, "Failed to add stdin to epoll.");

    // Add server socket to epoll
    ev.events = EPOLLIN;
    ev.data.fd = sock;
    rc = epoll_ctl(epoll_fd, EPOLL_CTL_ADD, sock, &ev);
    DIE(rc < 0, "Failed to add server socket to epoll.");

    // Send client ID to server
    LOG("Sending ID to server...");
    message_t *msg = (message_t *)calloc(1, sizeof(message_t));
    strcpy(msg->topic, "ID update");
    msg->type = ESTABLISH;
    msg->payload_type = STRING;
    strcpy(msg->payload, client_id);

    rc = send_message(sock, CONN_TCP, msg);
    DIE(rc < 0, "Failed to send id to server.");

    LOG("ID sent.");

    // Start poll loop
    while (1) {
        rc = epoll_wait(epoll_fd, &ev, 1, -1);
        DIE(rc < 0, "Failed to wait for epoll events.");

        if (ev.data.fd == STDIN_FILENO) {
            // STDIN: command
            char buff[BUFFER_SIZE];
            fgets(buff, BUFFER_SIZE, stdin);
            buff[strcspn(buff, "\n")] = 0;
            LOG("stdin: %s", buff);
            if (strcmp(buff, "exit") == 0) {
                // Perform exit
                break;
            }
        } else {
            // Socket message: topic update
            if (ev.events & EPOLLIN) {
                char buff[BUFFER_SIZE];
                int read_len = recv(ev.data.fd, buff, BUFFER_SIZE, 0);
                if (read_len == 0) {
                    // Server closed the connection, exit
                    break;
                }
            }
        }

    }

    close(sock);

}