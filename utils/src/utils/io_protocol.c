#include "io_protocol.h"

bool enviar_todo(int fd, const void* buffer, size_t size) {
    const char* ptr = (const char*) buffer;
    size_t enviados = 0;

    while (enviados < size)
    {
        ssize_t n = send(fd, ptr + enviados, size - enviados, 0);
        if (n <= 0) return false;
        enviados += (size_t) n;
    }
    return true;
}

bool recibir_todo(int fd, void* buffer, size_t size) {
    char* ptr = (char*) buffer;
    size_t recibidos = 0;

    while (recibidos < size)
    {
        ssize_t n = recv(fd, ptr + recibidos, size - recibidos, MSG_WAITALL);
        if (n <= 0) return false;
        recibidos += (size_t) n;
    }
    return true;
}

bool enviar_request_io(int fd, const t_io_request_header* header, const char* payload) {
    op_code cod = IO_REQUEST;
    if (!enviar_todo(fd, &cod, sizeof(op_code))) return false;
    if (!enviar_todo(fd, header, sizeof(t_io_request_header))) return false;
    if (header->payload_size > 0 && payload != NULL) {
        if (!enviar_todo(fd, payload, (size_t) header->payload_size)) return false;
    }
    return true;
}

bool recibir_request_io(int fd, t_io_request_header* header, char** payload) {
    *payload = NULL;

    if (!recibir_todo(fd, header, sizeof(t_io_request_header)))
        return false;
    
    if (header->payload_size > 0)
    {
        *payload = (char*) malloc((size_t) header->payload_size + 1);
        if (*payload == NULL) return false;
        if (!recibir_todo(fd, *payload, (size_t) header->payload_size))
        {
            free(*payload);
            *payload = NULL;
            return false;
        }
        (*payload)[header->payload_size] = '\0';
    }
    return true;
}

bool enviar_respuesta_io(int fd, const t_io_response_header* header, const char* payload) {
    op_code cod = IO_RESPONSE;
    if (!enviar_todo(fd, &cod, sizeof(op_code))) return false;
    if (!enviar_todo(fd, header, sizeof(t_io_response_header))) return false;
    if (header->payload_size > 0 && payload != NULL)
    {
        if (!enviar_todo(fd, payload, (size_t) header->payload_size))
            return false;
    }
    return true;
}

bool recibir_respuesta_io(int fd, t_io_response_header* header, char** payload) {
    *payload = NULL;

    int cod = 0;
    if (!recibir_todo(fd, &cod, sizeof(int))) return false;
    if (cod != IO_RESPONSE) return false;

    if (!recibir_todo(fd, header, sizeof(t_io_response_header))) return false;

    if (header->payload_size > 0)
    {
        *payload = (char*) malloc((size_t) header->payload_size + 1);
        if (*payload == NULL) return false;
        if (!recibir_todo(fd, *payload, (size_t) header->payload_size)) 
        {
            free(*payload);
            *payload = NULL;
            return false;
        }
        (*payload)[header->payload_size] = '\0';
    }
    return true;
}
