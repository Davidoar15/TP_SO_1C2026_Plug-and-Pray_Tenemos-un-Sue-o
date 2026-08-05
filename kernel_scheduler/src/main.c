#include "scheduler.h"

/*
 * Parsea QUEUES_ALGORITHMS="FIFO:RR:FIFO" y arma el array de t_cola_config.
 * Para FIFO/RR (no CMN) devuelve una sola cola con la config global.
 */
static t_cola_config* parsear_colas(t_config* cfg, t_log* logger,
                                     t_planificacion_algo algoritmo_global,
                                     int rr_quantum_ms,
                                     int* n_colas_out) {
    if (algoritmo_global != ALGO_CMN) {
        *n_colas_out = 1;
        t_cola_config* colas = malloc(sizeof(t_cola_config));
        colas[0].algoritmo  = algoritmo_global;
        colas[0].quantum_ms = rr_quantum_ms;
        return colas;
    }

    // Formato en config: QUEUES_ALGORITHMS=[FIFO,RR,FIFO]
    // config_get_array_value devuelve char** terminado en NULL
    char** partes = config_get_array_value(cfg, "QUEUES_ALGORITHMS");
    if (!partes || !partes[0]) {
        log_warning(logger, "CMN sin QUEUES_ALGORITHMS; usando una cola FIFO.");
        *n_colas_out = 1;
        t_cola_config* colas = malloc(sizeof(t_cola_config));
        colas[0].algoritmo  = ALGO_FIFO;
        colas[0].quantum_ms = 0;
        if (partes) free(partes);
        return colas;
    }

    int n = 0;
    while (partes[n] != NULL) n++;

    t_cola_config* colas = malloc(n * sizeof(t_cola_config));
    for (int i = 0; i < n; i++) {
        if (strcasecmp(partes[i], "RR") == 0) {
            colas[i].algoritmo  = ALGO_RR;
            colas[i].quantum_ms = rr_quantum_ms;
        } else {
            colas[i].algoritmo  = ALGO_FIFO;
            colas[i].quantum_ms = 0;
        }
        log_info(logger, "Cola %d: %s (quantum=%d ms)", i, partes[i], colas[i].quantum_ms);
    }

    for (int i = 0; partes[i] != NULL; i++) free(partes[i]);
    free(partes);

    *n_colas_out = n;
    return colas;
}

int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s [Archivo Config] [Proceso Inicial]\n", argv[0]);
        return EXIT_FAILURE;
    }

    char* path_log = crear_ruta_log_instancia("kernel_scheduler");
    t_modulo_config* m = iniciar_modulo(argv[1], "KERNEL_SCHEDULER", path_log);
    free(path_log);

    char* ip_km    = config_get_string_value(m->config, "IP_KERNEL_MEMORY");
    char* puerto_km = config_get_string_value(m->config, "PUERTO_KERNEL_MEMORY");
    int fd_km = crear_conexion(m->logger, ip_km, puerto_km);

    if (fd_km == -1) {
        log_error(m->logger, "No se pudo conectar con el Kernel Memory");
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    if (!realizar_handshake_cliente(fd_km, "SCHEDULER", m->logger, "Kernel Memory")) {
        liberar_conexion(fd_km);
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    // Segunda conexión, exclusiva para que KM empuje KM_MEMORY_AVAILABLE /
    // KM_MEMORY_CORRUPTED sin mezclarse con el canal de pedido/respuesta.
    int fd_km_notif = crear_conexion(m->logger, ip_km, puerto_km);
    if (fd_km_notif == -1 || !realizar_handshake_cliente(fd_km_notif, "SCHEDULER_NOTIF", m->logger, "Kernel Memory")) {
        log_error(m->logger, "No se pudo abrir el canal de notificaciones con Kernel Memory");
        liberar_conexion(fd_km);
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    char* algo_str = config_get_string_value(m->config, "PLANIFICATION_ALGORITHM");
    t_planificacion_algo algoritmo = ALGO_FIFO;
    if (algo_str) {
        if (strcasecmp(algo_str, "RR")  == 0) algoritmo = ALGO_RR;
        if (strcasecmp(algo_str, "CMN") == 0) algoritmo = ALGO_CMN;
    }

    int rr_quantum_ms = 0;
    if (algoritmo == ALGO_RR || algoritmo == ALGO_CMN)
        rr_quantum_ms = config_get_int_value(m->config, "RR_QUANTUM");

    bool queue_preemption = false;
    char* preemption_str = config_get_string_value(m->config, "QUEUE_PREEMPTION");
    if (preemption_str && strcasecmp(preemption_str, "TRUE") == 0)
        queue_preemption = true;

    const char* nombre_algo = algoritmo == ALGO_RR  ? "RR"  :
                              algoritmo == ALGO_CMN ? "CMN" : "FIFO";
    log_info(m->logger, "Algoritmo de planificación: %s", nombre_algo);

    int n_colas = 1;
    t_cola_config* configs_colas = parsear_colas(m->config, m->logger,
                                                   algoritmo, rr_quantum_ms,
                                                   &n_colas);

    int suspension_timeout_ms = config_get_int_value(m->config, "SUSPENSION_TIMEOUT");

    t_scheduler_state* scheduler = scheduler_state_crear(
        m->logger, fd_km, argv[2],
        n_colas, configs_colas, queue_preemption,
        suspension_timeout_ms
    );
    free(configs_colas);

    t_atender_notif_km_args* args_notif = malloc(sizeof(t_atender_notif_km_args));
    args_notif->fd_notif  = fd_km_notif;
    args_notif->logger    = m->logger;
    args_notif->scheduler = scheduler;
    pthread_t hilo_notif;
    pthread_create(&hilo_notif, NULL, atender_notificaciones_km, args_notif);
    pthread_detach(hilo_notif);

    char* puerto_escucha = config_get_string_value(m->config, "PUERTO_ESCUCHA");
    int socket_servidor = iniciar_servidor(m->logger, puerto_escucha);

    while (1) {
        int fd_cliente = esperar_cliente(m->logger, socket_servidor);
        if (fd_cliente != -1) {
            pthread_t hilo;
            t_atender_cliente_scheduler_args* args =
                malloc(sizeof(t_atender_cliente_scheduler_args));
            args->fd_cliente = fd_cliente;
            args->logger     = m->logger;
            args->scheduler  = scheduler;
            pthread_create(&hilo, NULL, atender_cliente_scheduler, args);
            pthread_detach(hilo);
        }
    }

    scheduler_state_destruir(scheduler);
    liberar_conexion(fd_km);
    liberar_conexion(socket_servidor);
    finalizar_modulo(m);
    return 0;
}
