#include "cpu.h"

static bool handshake_modulo(
    t_cpu_runtime* cpu,
    int* fd,
    const char* ip,
    const char* puerto,
    const char* nombre_modulo,
    const char* prefijo_id
) {
    *fd = crear_conexion(cpu->modulo->logger, ip, puerto);
    if (*fd == -1) {
        log_error(cpu->modulo->logger, "No se pudo conectar con %s", nombre_modulo);
        return false;
    }

    char* id_formateado = string_from_format("%s_%s", prefijo_id, cpu->id_cpu);
    bool ok = realizar_handshake_cliente(*fd, id_formateado, cpu->modulo->logger, nombre_modulo);
    free(id_formateado);

    if (!ok) {
        liberar_conexion(*fd);
        *fd = -1;
        return false;
    }

    return true;
}

int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s [Archivo Config] [ID_CPU]\n", argv[0]);
        return EXIT_FAILURE;
    }

    char* id_cpu = argv[2];

    char* prefijo_log = string_from_format("cpu_%s", id_cpu);
    char* path_log    = crear_ruta_log_instancia(prefijo_log);

    t_modulo_config* m = iniciar_modulo(argv[1], "CPU", path_log);

    free(prefijo_log);
    free(path_log);

    log_info(m->logger, "Iniciando CPU ID: %s", id_cpu);

    t_cpu_runtime* cpu = cpu_crear(m, id_cpu);
    if (cpu == NULL) {
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    /* CONEXION a Kernel Memory */
    if (!handshake_modulo(
        cpu,
        &cpu->fd_kernel_memory,
        config_get_string_value(m->config, "IP_KERNEL_MEMORY"),
        config_get_string_value(m->config, "PUERTO_KERNEL_MEMORY"),
        "Kernel Memory",
        "CPU"
    )) {
        cpu_destruir(cpu);
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    /* Receive KM_CONFIG (segment_max_size sent by KM right after handshake) */
    int km_cfg = recibir_operacion(cpu->fd_kernel_memory);
    if (km_cfg != KM_CONFIG) {
        log_error(m->logger, "No se recibió KM_CONFIG de Kernel Memory (cod=%d)", km_cfg);
        cpu_destruir(cpu);
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }
    if (recv(cpu->fd_kernel_memory, &cpu->segment_max_size, sizeof(uint32_t), MSG_WAITALL)
            != sizeof(uint32_t)) {
        log_error(m->logger, "Error recibiendo segment_max_size de Kernel Memory");
        cpu_destruir(cpu);
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }
    log_info(m->logger, "## KM_CONFIG recibido - Segment Max Size: %u", cpu->segment_max_size);

    /* CONEXION a Kernel Scheduler */
    if (!handshake_modulo(
        cpu,
        &cpu->fd_kernel_scheduler,
        config_get_string_value(m->config, "IP_KERNEL_SCHEDULER"),
        config_get_string_value(m->config, "PUERTO_KERNEL_SCHEDULER"),
        "Kernel Scheduler",
        "CPU"
    )) {
        cpu_destruir(cpu);
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    log_info(cpu->modulo->logger, "CPU lista y conectada. Esperando despachos...");

    /* BUCLE PRINCIPAL DE EJECUCION */
    while (1) {
        int pid = -1;

        if (!cpu_esperar_despacho(cpu, &pid)) {
            log_info(cpu->modulo->logger, "## Scheduler cerrado, CPU finalizando");
            break;
        }

        log_info(cpu->modulo->logger, "## PID: %d - Despachado a CPU", pid);

        if (!cpu_ejecutar_proceso(cpu, pid)) {
            log_error(cpu->modulo->logger, "## PID: %d - Finalización anormal del ciclo de instrucción", pid);
            break;
        }
    }

    cpu_destruir(cpu);
    finalizar_modulo(m);
    return EXIT_SUCCESS;
}
