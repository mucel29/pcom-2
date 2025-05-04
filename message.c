#include "message.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <math.h>

#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>

#include "utils.h"

// strnlen is not standard apparently
size_t strnlen(const char *s, const size_t max_len) {
    for (size_t i = 0; i < max_len; i++) {
        if (s[i] == 0) {
            return i;
        }
    }

    return max_len;
}

ssize_t recv_tcp(const int sock, char *buffer, size_t size) {
    if (buffer == NULL) {
        return -1;
    }

    char *p = buffer;
    ssize_t recv_bytes = 0;

    do {
        recv_bytes = recv(sock, p, size, 0);
        if (recv_bytes < 0) {
            return recv_bytes;
        }

        p += recv_bytes;
        size -= recv_bytes;
    } while (recv_bytes > 0 && size > 0);

    return p - buffer;
}

ssize_t recv_udp(const int sock, char *buffer, const size_t size, struct sockaddr *from, socklen_t *addr_len) {
    char *p = buffer;
    return recvfrom(sock, p, size, 0, from, addr_len);
}

ssize_t recv_message(const int sock, const connection_type_t conn_type, message_t *message) {
    ssize_t rc = 0;

    if (conn_type == CONN_TCP) {
        // Read header
        // len (2b) + source (4b) + port (2b)
        const size_t header_len = sizeof(uint16_t) + sizeof(uint32_t) + sizeof(uint16_t);
        char header[8];

        rc = recv_tcp(sock, header, header_len);
        if (rc < header_len) {
            return rc;
        }

        uint16_t msg_len = ntohs(*(uint16_t *) header);
        uint32_t source_addr = ntohl(*((uint32_t *) (header + sizeof(uint16_t))));
        uint16_t source_port = ntohs(*(uint16_t *) (header + sizeof(uint16_t) + sizeof(uint32_t)));

        // Read the full message
        char *buffer = (char *)calloc(msg_len, sizeof(char));
        rc = recv_tcp(sock, buffer, msg_len);
        if (rc < msg_len) {
            free(buffer);
            return rc;
        }

        // Decode message
        decode_message(buffer, message);

        // Add the source and address to the message
        message->source.address = source_addr;
        message->source.port = source_port;

        free(buffer);
        return msg_len;
    }

    if (conn_type == CONN_UDP) {
        // Read the datagram
        char buffer[BUFFER_SIZE] = {0};
        struct sockaddr_in source;
        socklen_t source_len = sizeof(source);
        rc = recv_udp(sock, buffer, BUFFER_SIZE, (struct sockaddr*) &source, &source_len);
        if (rc < 0) {
            return rc;
        }

        // Decode the message
        decode_message(buffer, message);

        // Set source and port
        message->source.address = source.sin_addr.s_addr;
        message->source.port = source.sin_port;

        return rc;
    }


    return -1;
}

void decode_message(const char *buffer, message_t *message) {
    if (buffer == NULL) {
        return;
    }

    memset(message, 0, sizeof(message_t));
    char const *p = buffer;

    // Get the topic
    // const size_t topic_len = strnlen(p, TOPIC_SIZE);
    memcpy(message->topic, p, TOPIC_SIZE);

    p += TOPIC_SIZE;

    // Get payload type
    message->payload_type = (uint8_t)*p;
    p++;

    // Parse payload
    uint8_t sign;
    uint8_t exp;
    uint32_t abs_32;
    uint16_t abs_16;
    float f_val;
    int32_t i_val;
    size_t s_len;

    switch (message->payload_type) {
        case INT:
            // Read sign + abs value
            sign = *p++;
            memcpy(&abs_32, p, sizeof(uint32_t));
            abs_32 = ntohl(abs_32);

            // Get final value based on sign
            i_val = (sign ? -1 : 1) * (int32_t) abs_32;

            // Set it as the payload
            memcpy(message->payload, &i_val, sizeof(int32_t));
        break;
        case SHORT_REAL:
            // Read the abs value
            memcpy(&abs_16, p, sizeof(uint16_t));
            abs_16 = ntohs(abs_16);

            // Divide by 100.f to get the actual value
            f_val = (float)abs_16 / 100.f;

            // Set it as the payload
            memcpy(message->payload, &f_val, sizeof(float));
        break;
        case FLOAT:
            // Read sign + abs value + exp
            sign = *p++;
            memcpy(&abs_32, p, sizeof(uint32_t));
            abs_32 = ntohl(abs_32);
            p += sizeof(uint32_t);
            exp = *p;

            // Divide by 10^exp (or abs * 10^-exp)
            f_val = (float)abs_32 / powf(10, exp);

            // Get signed value
            f_val = sign ? -f_val : f_val;

            // Set it as the payload
            memcpy(message->payload, &f_val, sizeof(float));
        break;
        case STRING:
            // Just copy remaining bytes
            s_len = strnlen(p, PAYLOAD_SIZE);
            memcpy(message->payload, p, s_len);
            message->payload[s_len] = 0;
        break;
    }

}

ssize_t send_tcp(const int sock, const char *buffer, size_t size) {
    const char *p = buffer;
    ssize_t sent_bytes = 0;

    do {
        sent_bytes = send(sock, p, size, 0);
        if (sent_bytes < 0) {
            return sent_bytes;
        }

        p += sent_bytes;
        size -= sent_bytes;
    } while (sent_bytes > 0 && size > 0);

    return p - buffer;
}

ssize_t send_message(const int sock, const connection_type_t conn_type, const message_t *message) {
    if (conn_type == CONN_TCP) {
        // Prefix messages with len, source_addr, source_port
        const size_t header_len = sizeof(uint16_t) + sizeof(uint32_t) + sizeof(uint16_t);
        char buffer[BUFFER_SIZE] = {0};

        // Encode message
        encode_message(buffer, message);

        // Read message length
        uint16_t msg_len;
        memcpy(&msg_len, buffer, sizeof(uint16_t));
        msg_len = ntohs(msg_len);

        // Add prefix length
        msg_len += header_len;
        return send_tcp(sock, buffer, msg_len);
    }
    // UDP not implemented for sending

    return -1;
}

void encode_message(char *buffer, const message_t *message) {
    // Prefix messages with len, source_addr, source_port
    const size_t header_len = sizeof(uint16_t) + sizeof(uint32_t) + sizeof(uint16_t);
    char *p = buffer + header_len;

    // Copy the source and port to the buffer header
    const uint32_t source_addr = htonl(message->source.address);
    memcpy(buffer + sizeof(uint16_t), &source_addr, sizeof(uint32_t));

    const uint16_t source_port = htons(message->source.port);
    memcpy(buffer + sizeof(uint16_t) + sizeof(uint32_t), &source_port, sizeof(uint16_t));

    // Copy topic
    memcpy(p, message->topic, TOPIC_SIZE);
    p += TOPIC_SIZE;

    *p = message->payload_type;
    p++;

    // Encode payload
    uint8_t sign;
    uint8_t exp;
    uint32_t abs_32;
    uint16_t abs_16;
    float f_val;
    int32_t i_val;
    float f_abs;
    size_t s_len;

    switch (message->payload_type) {
        case INT:
            // Get signed value
            i_val = *((int32_t *)message->payload);

            // Get sign
            sign = i_val < 0;

            // Get absolute value
            abs_32 = htonl(abs(i_val));

            // Store them inside the buffer
            *p = (char)sign;
            p++;
            memcpy(p, &abs_32, sizeof(uint32_t));
            p += sizeof(uint32_t);
        break;
        case SHORT_REAL:
            // Get value
            f_val = *((float *)message->payload);

            // Multiply by 100
            abs_16 = htons((uint16_t)(f_val * 100));

            // Store it inside the buffer
            memcpy(p, &abs_16, sizeof(uint16_t));
            p += sizeof(uint16_t);
        break;
        case FLOAT:
            // Get signed value
            f_val = *((float *)message->payload);

            // Get sign
            sign = f_val < 0;

            // Get absolute value
            f_abs = fabsf(f_val);

            // Calculate the exponent to which it must be raised
            // To get rid of the decimals
            exp = 0;
            while ((f_abs - floorf(f_abs)) > 0 && exp < 10) {
                f_abs *= 10;
                exp++;
            }

            // Store them inside the buffer
            abs_32 = htonl((uint32_t)f_abs);
            *p = (char)sign;
            p++;
            memcpy(p, &abs_32, sizeof(uint32_t));
            p += sizeof(uint32_t);
            *p = (char)exp;
            p++;
        break;
        case STRING:
            // Copy the payload into the buffer
            s_len = strnlen(message->payload, PAYLOAD_SIZE);
            memcpy(p, message->payload, s_len);
            p[s_len] = 0;
            p += s_len + 1;
        break;
    }

    // Add the payload length
    uint16_t payload_len = (uint16_t)(p - (buffer + header_len));
    payload_len = htons(payload_len);
    memcpy(buffer, &payload_len, sizeof(uint16_t));
}

char *print_message(const message_t *message) {
    static char buffer[BUFFER_SIZE] = {0};
    // // Clean buffer
    // memset(buffer, 0, BUFFER_SIZE);

    // Check if source is available
    if (message->source.address > 0) {
        struct in_addr addr;
        addr.s_addr = message->source.address;
        sprintf(buffer, "%s:%d", inet_ntoa(addr), ntohs(message->source.port));
        strcat(buffer, " - ");
    }

    // Add topic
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