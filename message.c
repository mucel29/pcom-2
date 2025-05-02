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

#include "utils.h"

// strlnlen is not standard apparently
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

int recv_message(int sock, connection_type_t conn_type, message_t *message) {
    int rc = 0;
    if (conn_type == CONN_TCP) {
        uint16_t msg_len;
        rc = recv_tcp(sock, (char *)&msg_len, sizeof(uint16_t));
        if (rc < sizeof(uint16_t)) {
            return rc;
        }

        msg_len = ntohs(msg_len);
        char *buffer = (char *)calloc(msg_len, sizeof(char));
        rc = recv_tcp(sock, buffer, msg_len);
        if (rc < msg_len) {
            free(buffer);
            return rc;
        }

        decode_message(buffer, message);
        free(buffer);
        return msg_len;
    }


    return -1;
}

void decode_message(char *buffer, message_t *message) {

    char *p = buffer;
    // Get the topic
    size_t topic_len = strnlen(p, TOPIC_SIZE);
    memcpy(message->topic, p, topic_len);
    // Maybe this isn't needed if message is calloc'd
    if (topic_len == TOPIC_SIZE) {
        message->topic[TOPIC_SIZE] = 0;
        p += TOPIC_SIZE;
    } else {
        p += topic_len + 1; // Skip topic + null terminator
    }

    // Get payload type
    message->payload_type = (payload_type_t)*p;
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
            memcpy(message->payload, &f_val, sizeof(float));
        break;
        case STRING:
            // Just copy remaining bytes
            memcpy(message->payload, p, strlen(p));
        break;
    }

}

int send_tcp(int sock, char *buffer, size_t size) {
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

int send_message(int sock, connection_type_t conn_type, message_t *message) {
    int rc = 0;
    if (conn_type == CONN_TCP) {
        char buffer[BUFFER_SIZE];
        encode_message(buffer, message);
        uint16_t msg_len;
        memcpy(&msg_len, buffer, sizeof(uint16_t));
        msg_len = ntohs(msg_len);
        msg_len += sizeof(uint16_t);
        rc = send_tcp(sock, buffer, msg_len);
        if (rc < msg_len) {
            return rc;
        }

        return msg_len;
    }

    return -1;
}

void encode_message(char *buffer, message_t *message) {
    char *p = buffer + sizeof(uint16_t); // Leave space for the length
    size_t topic_len = strlen(message->topic);

    memcpy(p, message->topic, topic_len);
    p += topic_len;
    if (topic_len < TOPIC_SIZE) {
        *p = 0;
        p++;
    }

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
            while (f_abs < (uint32_t) f_abs && exp < 10) {
                f_abs *= 10;
                exp++;
            }
            abs_32 = htonl((uint32_t) f_abs);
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
    uint16_t payload_len = (uint16_t)(p - (buffer + sizeof(uint16_t)));
    payload_len = htons(payload_len);
    memcpy(buffer, &payload_len, sizeof(uint16_t));
}