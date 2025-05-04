#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>

#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>

#include "utils.h"
#include "message.h"

int main(const int argc, const char **argv) {
    DIE(argc < 4, "Not enough arguments.\nusage: ./subscriber <ID_CLIENT> <IP_SERVER> <PORT_SERVER>");
    // Disable stdout buffering
    setvbuf(stdout, NULL, _IONBF, BUFSIZ);

    ssize_t rc = 0;

    // Copy client id
    char client_id[CLIENT_ID_LEN + 1] = {0};
    strcpy(client_id, argv[1]);

    // Parse address from Human readable format
    const char *server_ip_hr = argv[2];

    struct in_addr server_ip;
    rc = inet_pton(AF_INET, server_ip_hr, &server_ip.s_addr);
    DIE(rc < 0, "Failed to parse IP address.");

    // Parse port

    char *end_arg;
    const uint16_t server_port = strtol(argv[3], &end_arg, 10);
    DIE(*end_arg != 0, "Invalid port number");

    // Create socket

    const int sock = socket(AF_INET, SOCK_STREAM, 0);
    DIE(sock < 0, "Failed to create socket");

    // Disable Nagle

    const int opt = 1;
    rc = setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(int));
    DIE(rc < 0, "Failed to disable Nagle.");

    // Connect to server

    struct sockaddr_in server = {0};
    server.sin_family = AF_INET;
    server.sin_port = htons(server_port);
    server.sin_addr = server_ip;

    rc = connect(sock, (struct sockaddr *)&server, sizeof(server));
    DIE(rc < 0, "Failed to connect to server.");

    // epoll
    struct epoll_event ev;
    const int epoll_fd = epoll_create(2);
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

    // Send client ID to server (raw string)
    rc = send_tcp(sock, client_id, CLIENT_ID_LEN);
    DIE(rc < 0, "Failed to send ID to server.");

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

            // Exit command
            if (strcmp(buff, "exit") == 0) {
                break;
            }

            // Other command (only subscribed)
            char *p = strtok(buff, " \t");
            char command[51];
            strcpy(command, p);

            uint8_t sign = 0;
            uint32_t sub = 0;
            if (strcmp(command, "subscribe") == 0) {
                sub = 1;
            } else if (strcmp(command, "unsubscribe") == 0) {
                sub = 0;
            } else {
                continue;
            }

            // Here we're sure the command is to subscribe / unsubscribe

            p = strtok(NULL, " \t");
            if (p == NULL) {
                // No topic specified
                continue;
            }

            message_t *msg = (message_t *)calloc(1, sizeof(message_t));

            // Copy topic
            strcpy(msg->topic, p);

            // Set subscribe payload
            msg->payload_type = INT;

            // Copy subscribe payload
            memcpy(msg->payload, &sign, sizeof(uint8_t));
            memcpy(msg->payload + sizeof(uint8_t), &sub, sizeof(uint32_t));

            // Send subscribe request
            rc = send_message(sock, CONN_TCP, msg);
            DIE(rc < 0, "Failed to send subscribe request to server.");

            printf("%s topic %s\n", sub ? "Subscribed to" : "Unsubscribed from", msg->topic);
        } else {
            // Socket message: topic update
            if (ev.events & EPOLLIN) {

                // Read the incoming message
                message_t *msg = (message_t *)calloc(1, sizeof(message_t));
                rc = recv_message(sock, CONN_TCP, msg);
                DIE(rc < 0, "Failed to receive message.");

                // Server closed the socket (or crashed)
                if (rc == 0) {
                    break;
                }

                // Print the received message
                char *s_msg = print_message(msg);
                printf("%s\n", s_msg);
                free(msg);
            }
        }

    }

    close(sock);
}
