#include "kernel_memory.h"

int main(int argc, char* argv[]) {
    if (argc < 2) {
        fprintf(stderr, "Uso: %s [Archivo Config]\n", argv[0]);
        return EXIT_FAILURE;
    }

    char* path_log = crear_ruta_log_instancia("kernel_memory");
    t_modulo_config* m = iniciar_modulo(argv[1], "KERNEL_MEMORY", path_log);
    free(path_log);

    char* scripts_basepath    = config_get_string_value(m->config, "SCRIPTS_BASEPATH");
    char* allocation_strategy = config_get_string_value(m->config, "ALLOCATION_STRATEGY");
    int   compaction_delay_ms  = config_get_int_value(m->config, "COMPACTION_DELAY");
    int   instruction_delay_ms = config_get_int_value(m->config, "INSTRUCTION_DELAY");
    uint32_t segment_max_size  = (uint32_t) config_get_int_value(m->config, "SEGMENT_MAX_SIZE");

    t_km_state* state = km_state_crear(m->logger, scripts_basepath,
                                        allocation_strategy,
                                        compaction_delay_ms, instruction_delay_ms,
                                        segment_max_size);

    char* puerto = config_get_string_value(m->config, "PUERTO_ESCUCHA");
    int socket_servidor = iniciar_servidor(m->logger, puerto);

    log_info(m->logger, "## Kernel Memory en puerto %s - Estrategia: %s - SEGMENT_MAX_SIZE: %u",
             puerto, allocation_strategy, segment_max_size);

    while (1) {
        int fd_cliente = esperar_cliente(m->logger, socket_servidor);
        if (fd_cliente != -1) {
            pthread_t hilo;
            t_km_args* args = malloc(sizeof(t_km_args));
            args->fd_cliente = fd_cliente;
            args->logger     = m->logger;
            args->state      = state;
            pthread_create(&hilo, NULL, atender_cliente_memory, args);
            pthread_detach(hilo);
        }
    }

    km_state_destruir(state);
    liberar_conexion(socket_servidor);
    finalizar_modulo(m);
    return 0;
}
