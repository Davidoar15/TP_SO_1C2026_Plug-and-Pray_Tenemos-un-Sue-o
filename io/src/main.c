#include <utils/io_protocol.h>

static char* leer_linea_stdin(void) {
    char* linea = NULL;
    size_t cap = 0;
    ssize_t n = getline(&linea, &cap, stdin);

    if (n < 0) {
        free(linea);
        return NULL;
    }

    if (n > 0 && linea[n - 1] == '\n') {
        linea[n - 1] = '\0';
    }

    return linea;
}

int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s [Archivo Config] [Tipo (STDIN/STDOUT/SLEEP)]\n", argv[0]);
        return EXIT_FAILURE;
    }

    char* tipo_io = argv[2];
    char* prefijo_log = string_from_format("io_%s", tipo_io);
    char* path_log = crear_ruta_log_instancia(prefijo_log);
    t_modulo_config* m = iniciar_modulo(argv[1], argv[2], path_log);

    free(path_log);
    free(prefijo_log);

    log_info(m->logger, "Iniciando interfaz %s", tipo_io);

    int fd_ks = crear_conexion(
        m->logger,
        config_get_string_value(m->config, "IP_KERNEL_SCHEDULER"),
        config_get_string_value(m->config, "PUERTO_KERNEL_SCHEDULER")
    );

    if (fd_ks == -1) {
        log_error(m->logger, "No se pudo conectar con el Kernel Scheduler");
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    if (!realizar_handshake_cliente(fd_ks, tipo_io, m->logger, "Kernel Scheduler")) {
        liberar_conexion(fd_ks);
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    log_info(m->logger, "Interfaz %s lista y esperando instrucciones...", tipo_io);

    while (1) {
        int cod = recibir_operacion(fd_ks);
        if (cod == -1) {
            log_error(m->logger, "Kernel Scheduler se ha desconectado. Finalizando IO.");
            break;
        }

        if (cod != IO_REQUEST) {
            log_warning(m->logger, "Operacion desconocida en IO");
            continue;
        }

        t_io_request_header req;
        char* payload = NULL;

        if (!recibir_request_io(fd_ks, &req, &payload)) {
            log_error(m->logger, "Error recibiendo trabajo IO");
            free(payload);
            break;
        }

        t_io_response_header resp = {
            .pid = req.pid,
            .status = 0,
            .payload_size = 0
        };

        char* payload_respuesta = NULL;

        log_info(m->logger, "## PID: %d - Inicio de IO", req.pid);

        if (req.tipo_io == IO_SLEEP) {
            log_info(m->logger, "## PID: %d - Haciendo sleep por %d milisegundos.", req.pid, req.parametro_1);
            usleep((unsigned int) req.parametro_1 * 1000u);
        } else if (req.tipo_io == IO_STDIN) {
            log_info(m->logger, "## PID: %d - Ingrese %d caracteres:", req.pid, req.parametro_2);
            printf("## PID: %d - Ingrese %d caracteres: ", req.pid, req.parametro_2);
            fflush(stdout);

            payload_respuesta = leer_linea_stdin();
            if (payload_respuesta == NULL) {
                resp.status = 1;
            } else {
                int tam = req.parametro_2;
                char* ajustado = malloc((size_t) tam + 1);
                if (ajustado != NULL) {
                    int leido = (int) strlen(payload_respuesta);
                    if (leido >= tam) {
                        memcpy(ajustado, payload_respuesta, (size_t) tam);
                    } else {
                        memcpy(ajustado, payload_respuesta, (size_t) leido);
                        memset(ajustado + leido, '\0', (size_t)(tam - leido));
                    }
                    ajustado[tam] = '\0';
                    free(payload_respuesta);
                    payload_respuesta = ajustado;
                }
                resp.payload_size = tam;
            }
        } else if (req.tipo_io == IO_STDOUT) {
            log_info(m->logger, "## PID: %d - %s", req.pid, payload != NULL ? payload : "");
        } else {
            resp.status = 1;
        }

        log_info(m->logger, "## PID: %d - Fin de IO", req.pid);

        if (!enviar_respuesta_io(fd_ks, &resp, payload_respuesta)) {
            log_error(m->logger, "Error enviando respuesta IO");
            free(payload);
            free(payload_respuesta);
            break;
        }

        free(payload);
        free(payload_respuesta);
    }

    liberar_conexion(fd_ks);
    finalizar_modulo(m);
    return EXIT_SUCCESS;
}