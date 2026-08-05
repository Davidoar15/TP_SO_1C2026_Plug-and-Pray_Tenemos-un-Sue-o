#include "cpu_protocol.h"

#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>

static bool enviar_todo(int fd, const void* buffer, size_t size) {
    const char* ptr = (const char*) buffer;
    size_t enviados = 0;

    while (enviados < size) {
        ssize_t n = send(fd, ptr + enviados, size - enviados, 0);
        if (n <= 0) return false;
        enviados += (size_t) n;
    }

    return true;
}

static bool recibir_todo(int fd, void* buffer, size_t size) {
    char* ptr = (char*) buffer;
    size_t recibidos = 0;

    while (recibidos < size) {
        ssize_t n = recv(fd, ptr + recibidos, size - recibidos, MSG_WAITALL);
        if (n <= 0) return false;
        recibidos += (size_t) n;
    }

    return true;
}

bool cpu_enviar_dispatch(int fd, int pid) {
    op_code cod = PAQUETE;
    t_cpu_dispatch dispatch = {
        .pid = pid
    };

    if (!enviar_todo(fd, &cod, sizeof(op_code))) return false;
    if (!enviar_todo(fd, &dispatch, sizeof(t_cpu_dispatch))) return false;

    return true;
}

bool cpu_recibir_dispatch(int fd, int* pid) {
    int cod = recibir_operacion(fd);
    if (cod == -1 || cod != PAQUETE) return false;

    t_cpu_dispatch dispatch;
    if (!recibir_todo(fd, &dispatch, sizeof(t_cpu_dispatch))) return false;

    *pid = dispatch.pid;
    return true;
}

bool cpu_enviar_fetch_request(int fd, int pid, uint32_t pc) {
    op_code cod = KM_FETCH;
    t_cpu_fetch_request request = {
        .pid = pid,
        .pc = pc
    };

    if (!enviar_todo(fd, &cod, sizeof(op_code))) return false;
    if (!enviar_todo(fd, &request, sizeof(t_cpu_fetch_request))) return false;

    return true;
}

bool cpu_recibir_fetch_response(int fd, char** instruccion) {
    int cod = recibir_operacion(fd);
    if (cod == -1 || cod != KM_FETCH) return false;

    t_cpu_fetch_response header;
    if (!recibir_todo(fd, &header, sizeof(t_cpu_fetch_response))) return false;

    *instruccion = malloc(header.tamanio_instruccion + 1);
    if (*instruccion == NULL) return false;

    if (header.tamanio_instruccion > 0) {
        if (!recibir_todo(fd, *instruccion, header.tamanio_instruccion)) {
            free(*instruccion);
            *instruccion = NULL;
            return false;
        }
    }

    (*instruccion)[header.tamanio_instruccion] = '\0';
    return true;
}

bool cpu_enviar_syscall_protocol(int fd, int pid, const char* syscall, const char* parametros) {
    op_code cod = PAQUETE;
    t_cpu_syscall_header header = {
        .pid = pid,
        .syscall_size = syscall ? (uint32_t) strlen(syscall) : 0,
        .parametros_size = parametros ? (uint32_t) strlen(parametros) : 0
    };

    if (!enviar_todo(fd, &cod, sizeof(op_code))) return false;
    if (!enviar_todo(fd, &header, sizeof(t_cpu_syscall_header))) return false;
    if (header.syscall_size > 0 && !enviar_todo(fd, syscall, header.syscall_size)) return false;
    if (header.parametros_size > 0 && !enviar_todo(fd, parametros, header.parametros_size)) return false;

    return true;
}

bool cpu_recibir_syscall_body(int fd, int* pid, char** syscall, char** parametros) {
    t_cpu_syscall_header header;
    if (!recibir_todo(fd, &header, sizeof(t_cpu_syscall_header))) return false;

    *pid = header.pid;
    *syscall = NULL;
    *parametros = NULL;

    if (header.syscall_size > 0) {
        *syscall = malloc(header.syscall_size + 1);
        if (*syscall == NULL) return false;

        if (!recibir_todo(fd, *syscall, header.syscall_size)) {
            free(*syscall);
            *syscall = NULL;
            return false;
        }
        (*syscall)[header.syscall_size] = '\0';
    }

    if (header.parametros_size > 0) {
        *parametros = malloc(header.parametros_size + 1);
        if (*parametros == NULL) {
            free(*syscall);
            *syscall = NULL;
            return false;
        }

        if (!recibir_todo(fd, *parametros, header.parametros_size)) {
            free(*syscall);
            free(*parametros);
            *syscall = NULL;
            *parametros = NULL;
            return false;
        }
        (*parametros)[header.parametros_size] = '\0';
    }

    return true;
}

bool cpu_recibir_syscall(int fd, int* pid, char** syscall, char** parametros) {
    int cod = recibir_operacion(fd);
    if (cod == -1 || cod != PAQUETE) return false;
    return cpu_recibir_syscall_body(fd, pid, syscall, parametros);
}

bool cpu_enviar_get_context(int fd, int pid) {
    op_code cod = KM_GET_CONTEXT;
    if (!enviar_todo(fd, &cod, sizeof(op_code))) return false;
    if (!enviar_todo(fd, &pid, sizeof(int))) return false;
    return true;
}

bool cpu_enviar_set_context(int fd, int pid, const t_km_context_body* ctx) {
    op_code cod = KM_SET_CONTEXT;
    if (!enviar_todo(fd, &cod, sizeof(op_code))) return false;
    if (!enviar_todo(fd, &pid, sizeof(int))) return false;
    if (!enviar_todo(fd, ctx, sizeof(t_km_context_body))) return false;
    return true;
}

bool km_recibir_get_context_request(int fd, int* pid) {
    return recibir_todo(fd, pid, sizeof(int));
}

bool km_enviar_context_response_con_segmentos(int fd, const t_km_context_body* ctx,
                                               const t_km_segment_descriptor* segs,
                                               uint32_t n_segs) {
    op_code cod = KM_GET_CONTEXT;
    if (!enviar_todo(fd, &cod, sizeof(op_code))) return false;
    if (!enviar_todo(fd, ctx, sizeof(t_km_context_body))) return false;
    if (!enviar_todo(fd, &n_segs, sizeof(uint32_t))) return false;
    if (n_segs > 0 && segs != NULL)
        if (!enviar_todo(fd, segs, n_segs * sizeof(t_km_segment_descriptor))) return false;
    return true;
}

bool cpu_recibir_context_response_con_segmentos(int fd, t_km_context_body* ctx,
                                                 t_km_segment_descriptor** segs_out,
                                                 uint32_t* n_segs_out) {
    int cod = recibir_operacion(fd);
    if (cod == -1 || cod != KM_GET_CONTEXT) return false;
    if (!recibir_todo(fd, ctx, sizeof(t_km_context_body))) return false;

    uint32_t n;
    if (!recibir_todo(fd, &n, sizeof(uint32_t))) return false;

    *n_segs_out = n;
    if (n == 0) {
        *segs_out = NULL;
        return true;
    }

    *segs_out = malloc(n * sizeof(t_km_segment_descriptor));
    if (*segs_out == NULL) return false;

    if (!recibir_todo(fd, *segs_out, n * sizeof(t_km_segment_descriptor))) {
        free(*segs_out);
        *segs_out = NULL;
        return false;
    }
    return true;
}

bool cpu_recibir_set_context_ack(int fd) {
    int cod = recibir_operacion(fd);
    return cod == KM_SET_CONTEXT;
}

bool km_recibir_set_context_request(int fd, int* pid, t_km_context_body* ctx) {
    if (!recibir_todo(fd, pid, sizeof(int))) return false;
    return recibir_todo(fd, ctx, sizeof(t_km_context_body));
}

bool cpu_enviar_get_sticks(int fd) {
    op_code cod = KM_GET_STICKS;
    return enviar_todo(fd, &cod, sizeof(op_code));
}

bool km_enviar_sticks_info(int fd, const t_km_stick_info* sticks, uint32_t n) {
    op_code cod = KM_STICKS_INFO;
    if (!enviar_todo(fd, &cod, sizeof(op_code))) return false;
    if (!enviar_todo(fd, &n, sizeof(uint32_t))) return false;
    if (n > 0 && !enviar_todo(fd, sticks, n * sizeof(t_km_stick_info))) return false;
    return true;
}

bool cpu_recibir_sticks_info(int fd, t_km_stick_info** sticks_out, uint32_t* n_out) {
    int cod = recibir_operacion(fd);
    if (cod == -1 || cod != KM_STICKS_INFO) return false;

    uint32_t n;
    if (!recibir_todo(fd, &n, sizeof(uint32_t))) return false;

    *n_out = n;
    if (n == 0) {
        *sticks_out = NULL;
        return true;
    }

    *sticks_out = malloc(n * sizeof(t_km_stick_info));
    if (*sticks_out == NULL) return false;

    if (!recibir_todo(fd, *sticks_out, n * sizeof(t_km_stick_info))) {
        free(*sticks_out);
        *sticks_out = NULL;
        return false;
    }
    return true;
}
