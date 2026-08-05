#include "memory_stick.h"

int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s [Archivo Config] [Tamaño]\n", argv[0]);
        return EXIT_FAILURE;
    }

    uint32_t tamanio = (uint32_t) atoi(argv[2]);

    char* prefijo_log = string_from_format("memory_stick_%s", argv[2]);
    char* path_log    = crear_ruta_log_instancia(prefijo_log);
    t_modulo_config* m = iniciar_modulo(argv[1], "MEMORY_STICK", path_log);
    free(path_log);
    free(prefijo_log);

    // Reservar la memoria que este stick representa
    t_stick_state* stick = malloc(sizeof(t_stick_state));
    stick->datos           = calloc(tamanio, 1);
    stick->tamanio         = tamanio;
    stick->memory_delay_ms = config_get_int_value(m->config, "MEMORY_DELAY");
    pthread_mutex_init(&stick->mutex, NULL);

    // Conectarse al Kernel Memory
    char* ip_km     = config_get_string_value(m->config, "IP_KERNEL_MEMORY");
    char* puerto_km = config_get_string_value(m->config, "PUERTO_KERNEL_MEMORY");
    int fd_km = crear_conexion(m->logger, ip_km, puerto_km);

    if (fd_km == -1) {
        log_error(m->logger, "No se pudo conectar con el Kernel Memory");
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    char* id_stick = string_from_format("STICK_%u", tamanio);
    if (!realizar_handshake_cliente(fd_km, id_stick, m->logger, "Kernel Memory")) {
        free(id_stick);
        liberar_conexion(fd_km);
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }
    free(id_stick);

    // Informar al KM el tamaño de este stick y el puerto donde escucha a las CPUs
    // (las CPUs se conectan directo a este módulo para MOV_IN/MOV_OUT/COPY_MEM;
    // KM necesita reenviarles este dato para que sepan a dónde conectarse)
    char* puerto_escucha = config_get_string_value(m->config, "PUERTO_ESCUCHA");
    ms_informar_tamanio(fd_km, tamanio, (uint32_t) atoi(puerto_escucha));

    // Hilo que atiende comandos MS_READ/MS_WRITE enviados por KM sobre fd_km
    t_atender_cliente_stick_args* args_km = malloc(sizeof(t_atender_cliente_stick_args));
    args_km->fd_cliente = fd_km;
    args_km->logger     = m->logger;
    args_km->stick      = stick;
    pthread_t hilo_km;
    pthread_create(&hilo_km, NULL, atender_km_desde_stick, args_km);
    pthread_detach(hilo_km);

    // Servidor para las CPUs
    int socket_servidor = iniciar_servidor(m->logger, puerto_escucha);

    while (1) {
        int fd_cliente = esperar_cliente(m->logger, socket_servidor);
        if (fd_cliente != -1) {
            pthread_t hilo;
            t_atender_cliente_stick_args* args = malloc(sizeof(t_atender_cliente_stick_args));
            args->fd_cliente = fd_cliente;
            args->logger     = m->logger;
            args->stick      = stick;

            pthread_create(&hilo, NULL, atender_cliente_stick, args);
            pthread_detach(hilo);
        }
    }

    pthread_mutex_destroy(&stick->mutex);
    free(stick->datos);
    free(stick);
    liberar_conexion(fd_km);
    liberar_conexion(socket_servidor);
    finalizar_modulo(m);
    return 0;
}
