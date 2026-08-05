#include <utils/utils.h>
#include <fcntl.h>

// Abre (creándolo si hace falta) el archivo de SWAP y lo deja del tamaño
// configurado. El enunciado asume que arranca siempre libre, por lo que no
// hace falta inicializar su contenido.
static int abrir_archivo_swap(t_log* logger, const char* path, uint32_t tamanio) {
    int fd = open(path, O_RDWR | O_CREAT, 0664);
    if (fd == -1) {
        log_error(logger, "No se pudo abrir/crear el archivo de SWAP: %s", path);
        return -1;
    }
    if (ftruncate(fd, (off_t) tamanio) == -1) {
        log_error(logger, "No se pudo dimensionar el archivo de SWAP a %u bytes", tamanio);
        close(fd);
        return -1;
    }
    return fd;
}

static void manejar_lectura_bloque(int fd_km, int fd_archivo, uint32_t block_size, t_log* logger) {
    uint32_t numero_bloque;
    recv(fd_km, &numero_bloque, sizeof(uint32_t), MSG_WAITALL);

    uint8_t* buffer = malloc(block_size);
    if (pread(fd_archivo, buffer, block_size, (off_t) numero_bloque * block_size) < 0)
        log_error(logger, "No se pudo leer el bloque %u del archivo de SWAP", numero_bloque);

    log_info(logger, "## Lectura del bloque: %u", numero_bloque);
    send(fd_km, buffer, block_size, 0);
    free(buffer);
}

static void manejar_escritura_bloque(int fd_km, int fd_archivo, uint32_t block_size, t_log* logger) {
    uint32_t numero_bloque;
    recv(fd_km, &numero_bloque, sizeof(uint32_t), MSG_WAITALL);

    uint8_t* buffer = malloc(block_size);
    recv(fd_km, buffer, block_size, MSG_WAITALL);

    if (pwrite(fd_archivo, buffer, block_size, (off_t) numero_bloque * block_size) < 0)
        log_error(logger, "No se pudo escribir el bloque %u del archivo de SWAP", numero_bloque);
    free(buffer);

    log_info(logger, "## Escritura del bloque: %u", numero_bloque);
    op_code ack = SWAP_ACK;
    send(fd_km, &ack, sizeof(op_code), 0);
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        fprintf(stderr, "Uso: %s [Archivo Config]\n", argv[0]);
        return EXIT_FAILURE;
    }

    char* path_log = crear_ruta_log_instancia("swap");
    t_modulo_config* m = iniciar_modulo(argv[1], "SWAP", path_log);
    free(path_log);

    char* swap_path  = config_get_string_value(m->config, "SWAP_FILE_PATH");
    uint32_t swap_size  = (uint32_t) config_get_int_value(m->config, "SWAP_FILE_SIZE");
    uint32_t block_size = (uint32_t) config_get_int_value(m->config, "BLOCK_SIZE");

    int fd_archivo = abrir_archivo_swap(m->logger, swap_path, swap_size);
    if (fd_archivo == -1) {
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    char* ip_km     = config_get_string_value(m->config, "IP_KERNEL_MEMORY");
    char* puerto_km = config_get_string_value(m->config, "PUERTO_KERNEL_MEMORY");

    int fd_km = crear_conexion(m->logger, ip_km, puerto_km);
    if (fd_km == -1) {
        log_error(m->logger, "No se pudo establecer conexion con Kernel Memory");
        close(fd_archivo);
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    if (!realizar_handshake_cliente(fd_km, "SWAP", m->logger, "Kernel Memory")) {
        close(fd_archivo);
        liberar_conexion(fd_km);
        finalizar_modulo(m);
        return EXIT_FAILURE;
    }

    // Informar a Kernel Memory el tamaño de bloque y el tamaño total del SWAP
    op_code cod_info = SWAP_INFORM;
    send(fd_km, &cod_info, sizeof(op_code), 0);
    send(fd_km, &block_size, sizeof(uint32_t), 0);
    send(fd_km, &swap_size, sizeof(uint32_t), 0);

    while (1) {
        int cod = recibir_operacion(fd_km);
        if (cod == -1) {
            log_error(m->logger, "Kernel Memory se ha desconectado. Finalizando SWAP.");
            break;
        }

        if (cod == SWAP_READ) {
            manejar_lectura_bloque(fd_km, fd_archivo, block_size, m->logger);
        } else if (cod == SWAP_WRITE) {
            manejar_escritura_bloque(fd_km, fd_archivo, block_size, m->logger);
        } else {
            log_warning(m->logger, "Operacion desconocida recibida de Kernel Memory: %d", cod);
        }
    }

    close(fd_archivo);
    liberar_conexion(fd_km);
    finalizar_modulo(m);

    return 0;
}
