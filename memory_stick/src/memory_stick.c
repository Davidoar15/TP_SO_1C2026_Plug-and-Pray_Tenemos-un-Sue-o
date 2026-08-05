#include "memory_stick.h"

void ms_informar_tamanio(int fd_km, uint32_t tamanio, uint32_t puerto_escucha) {
    op_code op = MS_INFORM_SIZE;
    send(fd_km, &op, sizeof(op_code), 0);
    send(fd_km, &tamanio, sizeof(uint32_t), 0);
    send(fd_km, &puerto_escucha, sizeof(uint32_t), 0);
}

static void manejar_lectura(int fd, t_stick_state* stick, t_log* logger) {
    uint32_t direccion, tamanio;
    recv(fd, &direccion, sizeof(uint32_t), MSG_WAITALL);
    recv(fd, &tamanio,   sizeof(uint32_t), MSG_WAITALL);

    usleep(stick->memory_delay_ms * 1000);

    pthread_mutex_lock(&stick->mutex);
    uint8_t* buffer = malloc(tamanio);
    memcpy(buffer, stick->datos + direccion, tamanio);
    pthread_mutex_unlock(&stick->mutex);

    log_info(logger, "## Lectura de %u bytes", tamanio);
    send(fd, buffer, tamanio, 0);
    free(buffer);
}

static void manejar_escritura(int fd, t_stick_state* stick, t_log* logger) {
    uint32_t direccion, tamanio;
    recv(fd, &direccion, sizeof(uint32_t), MSG_WAITALL);
    recv(fd, &tamanio,   sizeof(uint32_t), MSG_WAITALL);

    uint8_t* buffer = malloc(tamanio);
    recv(fd, buffer, tamanio, MSG_WAITALL);

    usleep(stick->memory_delay_ms * 1000);

    pthread_mutex_lock(&stick->mutex);
    memcpy(stick->datos + direccion, buffer, tamanio);
    pthread_mutex_unlock(&stick->mutex);
    free(buffer);

    log_info(logger, "## Escritura de %u bytes", tamanio);

    op_code ack = MS_ACK;
    send(fd, &ack, sizeof(op_code), 0);
}

void* atender_km_desde_stick(void* args) {
    t_atender_cliente_stick_args* cast = (t_atender_cliente_stick_args*) args;
    int fd               = cast->fd_cliente;
    t_log* logger        = cast->logger;
    t_stick_state* stick = cast->stick;
    free(cast);

    while (1) {
        int cod = recibir_operacion(fd);
        if (cod == -1) {
            log_error(logger, "Kernel Memory se ha desconectado.");
            exit(EXIT_FAILURE);
        }
        switch ((op_code) cod) {
            case MS_READ:
                manejar_lectura(fd, stick, logger);
                break;
            case MS_WRITE:
                manejar_escritura(fd, stick, logger);
                break;
            default:
                log_warning(logger, "Operación desconocida del KM: %d", cod);
                break;
        }
    }
    return NULL;
}

void* atender_cliente_stick(void* args) {
    t_atender_cliente_stick_args* cast = (t_atender_cliente_stick_args*) args;
    int fd            = cast->fd_cliente;
    t_log* logger     = cast->logger;
    t_stick_state* stick = cast->stick;
    free(cast);

    int cod_op = recibir_operacion(fd);
    if (cod_op != HANDSHAKE) {
        log_error(logger, "Cliente conectado sin handshake");
        liberar_conexion(fd);
        return NULL;
    }

    char* id_modulo = recibir_mensaje(fd);
    if (strncmp(id_modulo, "CPU", 3) == 0) {
        log_info(logger, "## CPU %s Conectada", id_modulo + 4);
    }
    free(id_modulo);

    op_code respuesta = HANDSHAKE;
    send(fd, &respuesta, sizeof(op_code), 0);

    while (1) {
        int cod = recibir_operacion(fd);
        if (cod == -1) {
            log_debug(logger, "Conexion cerrada por el cliente");
            break;
        }
        switch ((op_code) cod) {
            case MS_READ:
                manejar_lectura(fd, stick, logger);
                break;
            case MS_WRITE:
                manejar_escritura(fd, stick, logger);
                break;
            default:
                log_warning(logger, "Operacion desconocida recibida: %d", cod);
                break;
        }
    }

    liberar_conexion(fd);
    return NULL;
}
