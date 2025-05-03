#include "message.h"

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <math.h>

#include <sys/types.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <arpa/inet.h>
#include <sys/epoll.h>

#include "utils.h"

// strnlen is not standard apparently
size_t strnlen(const char *s, size_t maxlen) {
    for (size_t i = 0; i < maxlen; i++) {
        if (s[i] == 0) {
            return i;
        }
    }

    return maxlen;
}

int recv_tcp(int sock, char *buffer, size_t size) {
    char *p = buffer;
    int recv_bytes = 0;

    do {
        recv_bytes = recv(sock, p, size, 0);
        if (recv_bytes < 0) {
            return -1;
        }

        p += recv_bytes;
        size -= recv_bytes;
    } while (recv_bytes > 0 && size > 0);

    return p - buffer;
}

int recv_udp(int sock, char *buffer, size_t size, struct sockaddr *from, socklen_t *addr_len) {
    char *p = buffer;

    LOG("calling recvfrom");
    int recv_bytes = recvfrom(sock, p, size, 0, from, addr_len);
    if (recv_bytes < 0) {
        return -1;
    }

    return recv_bytes;
}

int recv_message(int sock, connection_type_t conn_type, message_t *message) {
    int rc = 0;
    if (conn_type == CONN_TCP) {
        LOG("Receiving from a TCP connection")
        const size_t header_len = sizeof(uint16_t) + sizeof(uint32_t) + sizeof(uint16_t);
        char header[8];

        rc = recv_tcp(sock, header, header_len);
        if (rc < header_len) {
            return rc;
        }
        LOG("Received header");

        uint16_t msg_len = ntohs(*(uint16_t *) header);
        uint32_t source_addr = ntohl(*((uint32_t *) (header + sizeof(uint16_t))));
        uint16_t source_port = ntohs(*(uint16_t *) (header + sizeof(uint16_t) + sizeof(uint32_t)));
        //
        // msg_len = ntohs(msg_len);
        // source_addr = ntohl(source_addr);
        // source_port = ntohs(source_port);
        LOG("Reading message")
        char *buffer = (char *)calloc(msg_len, sizeof(char));
        rc = recv_tcp(sock, buffer, msg_len);
        if (rc < msg_len) {
            free(buffer);
            return rc;
        }

        LOG("Decoding message");
        decode_message(buffer, message);
        LOG("Decoded message");
        message->source.address = source_addr;
        message->source.port = source_port;
        free(buffer);
        return msg_len;
    }

    if (conn_type == CONN_UDP) {
        char buffer[BUFFER_SIZE];
        struct sockaddr_in source;
        socklen_t source_len = sizeof(source);
        rc = recv_udp(sock, buffer, BUFFER_SIZE, (struct sockaddr*) &source, &source_len);
        if (rc < 0) {
            return rc;
        }
        LOG("received %d bytes", rc);
        decode_message(buffer, message);
        message->source.address = source.sin_addr.s_addr;
        message->source.port = source.sin_port;

        return rc;
    }


    return -1;
}

void decode_message(char *buffer, message_t *message) {

    char *p = buffer;
    // LOG("print buffer");
    // for (int i = 0; i < 63; i++) {
    //     char c = p[i];
    //     if (c >= '0' && c <= 'z') {
    //         printf("%c", c);
    //     } else {
    //         printf("%d", c);
    //     }
    // }
    // printf("\n");
    // Get the topic
    size_t topic_len = strnlen(p, TOPIC_SIZE);
    memcpy(message->topic, p, topic_len);
    // Maybe this isn't needed if message is calloc'd

    LOG("topic size: %ld", topic_len);
    LOG("TOPIC: %s", message->topic);
    p += TOPIC_SIZE;
    // Get payload type
    LOG("payload type: %d", *p);
    message->payload_type = (uint8_t)*p;
    p++;

    // Parse payload
    uint8_t sign;
    uint8_t exp;
    uint32_t abs_32;
    uint16_t abs_16;
    float f_val;
    int32_t i_val;

    switch (message->payload_type) {
        case INT:
            sign = *p++;
            memcpy(&abs_32, p, sizeof(uint32_t));
            abs_32 = ntohl(abs_32);
            p += sizeof(uint32_t);
            i_val = (sign ? -1 : 1) * (int32_t) abs_32;
            memcpy(message->payload, &i_val, sizeof(int32_t));
        break;
        case SHORT_REAL:
            memcpy(&abs_16, p, sizeof(uint16_t));
            abs_16 = ntohs(abs_16);
            p += sizeof(uint16_t);
            f_val = abs_16 / 100.f;
            memcpy(message->payload, &f_val, sizeof(float));
        break;
        case FLOAT:
            sign = *p++;
            memcpy(&abs_32, p, sizeof(uint32_t));
            abs_32 = ntohl(abs_32);
            p += sizeof(uint32_t);
            exp = *p++;
            f_val = abs_32 / powf(10, exp);
            f_val = sign ? -f_val : f_val;
            memcpy(message->payload, &f_val, sizeof(float));
        break;
        case STRING:
            // Just copy remaining bytes
            memcpy(message->payload, p, strlen(p) + 1);
        break;
    }

}

int send_tcp(int sock, context_t *ctx, char *buffer, size_t size) {
    if (ctx == NULL) {
        char *p = buffer;
        int sent_bytes = 0;

        do {
            sent_bytes = send(sock, p, size, 0);
            if (sent_bytes < 0) {
                return -1;
            }

            p += sent_bytes;
            size -= sent_bytes;
        } while (sent_bytes > 0 && size > 0);

        return p - buffer;
    }
    if (ctx->send_buffer_pos + ctx->send_buffer_len + size > SEND_BUFFER_SIZE) {
        LOG("SEND BUFFER OVERFLOW");
        return -1;
    }
    memcpy(ctx->send_buffer + ctx->send_buffer_pos + ctx->send_buffer_len, buffer, size);
    ctx->send_buffer_len += size;

    struct epoll_event ev;
    ev.events = EPOLLIN | EPOLLOUT;
    ev.data.ptr = ctx;
    LOG("modifying epoll");
    return epoll_ctl(ctx->epoll_fd, EPOLL_CTL_MOD, sock, &ev);
}

int send_message(int sock, context_t *ctx, connection_type_t conn_type, message_t *message) {
    int rc = 0;
    if (conn_type == CONN_TCP) {
        // Prefix messages with len, source_addr, source_port
        const size_t header_len = sizeof(uint16_t) + sizeof(uint32_t) + sizeof(uint16_t);

        char buffer[BUFFER_SIZE];
        encode_message(buffer, message);
        // Read message length
        uint16_t msg_len;
        memcpy(&msg_len, buffer, sizeof(uint16_t));
        msg_len = ntohs(msg_len);

        // Add prefix length
        msg_len += header_len;
        rc = send_tcp(sock, ctx, buffer, msg_len);
        LOG("rc = %d", rc);
        return rc;
    } else {
        LOG("UDP sending not implemented.");
    }

    return -1;
}

void encode_message(char *buffer, message_t *message) {
    // Prefix messages with len, source_addr, source_port
    const size_t header_len = sizeof(uint16_t) + sizeof(uint32_t) + sizeof(uint16_t);
    char *p = buffer + header_len;

    const uint32_t source_addr = htonl(message->source.address);
    memcpy(buffer + sizeof(uint16_t), &source_addr, sizeof(uint32_t));

    const uint16_t source_port = htons(message->source.port);
    memcpy(buffer + sizeof(uint16_t) + sizeof(uint32_t), &source_port, sizeof(uint16_t));

    memcpy(p, message->topic, TOPIC_SIZE);
    p += TOPIC_SIZE;

    *p = (uint8_t)message->payload_type;
    p++;

    // Encode payload
    uint8_t sign;
    uint8_t exp;
    uint32_t abs_32;
    uint16_t abs_16;
    float f_val;
    int32_t i_val;
    float f_abs;

    switch (message->payload_type) {
        case INT:
            i_val = *((int32_t *)message->payload);
            sign = i_val < 0;
            abs_32 = htonl(abs(i_val));
            *p = sign;
            p++;
            memcpy(p, &abs_32, sizeof(uint32_t));
            p += sizeof(uint32_t);
        break;
        case SHORT_REAL:
            f_val = *((float *)message->payload);
            abs_16 = htons((uint16_t)(f_val * 100));
            memcpy(p, &abs_16, sizeof(uint16_t));
            p += sizeof(uint16_t);
        break;
        case FLOAT:
            f_val = *((float *)message->payload);
            sign = f_val < 0;
            f_abs = fabsf(f_val);
            exp = 0;
            while ((f_abs - floorf(f_abs)) > 0 && exp < 10) {
                f_abs *= 10;
                exp++;
            }
            abs_32 = htonl((uint32_t)f_abs);
            *p = sign;
            p++;
            memcpy(p, &abs_32, sizeof(uint32_t));
            p += sizeof(uint32_t);
            *p = exp;
            p++;
        break;
        case STRING:
            memcpy(p, message->payload, strlen(message->payload));
            p += strlen(message->payload);
        break;
    }

    // Add the payload length
    uint16_t payload_len = (uint16_t)(p - (buffer + header_len));
    payload_len = htons(payload_len);
    memcpy(buffer, &payload_len, sizeof(uint16_t));
}

char *print_message(message_t *message) {
    static char buffer[BUFFER_SIZE];
    // Clean buffer
    memset(buffer, 0, BUFFER_SIZE);

    // Check if source is available
    if (message->source.address > 0) {
        struct in_addr addr;
        addr.s_addr = message->source.address;
        sprintf(buffer, "%s:%d", inet_ntoa(addr), ntohs(message->source.port));
    }

    // Add topic
    strcat(buffer, " - ");
    strcat(buffer, message->topic);

    // Add data type and data
    strcat(buffer, " - ");
    char payload[PAYLOAD_SIZE + 1];
    switch (message->payload_type) {
        case INT:
            strcat(buffer, "INT");
            sprintf(payload, "%d", *((int32_t *)message->payload));
            break;
        case SHORT_REAL:
            strcat(buffer, "SHORT_REAL");
            sprintf(payload, "%.2f", *((float *)message->payload));
            break;
        case FLOAT:
            strcat(buffer, "FLOAT");
            sprintf(payload, "%.4f", *((float *)message->payload));
            break;
        case STRING:
            strcat(buffer, "STRING");
            strcpy(payload, message->payload);
            payload[PAYLOAD_SIZE] = 0;
            break;
    }
    strcat(buffer, " - ");
    strcat(buffer, payload);

    return buffer;
}