#include "utils.h"


//Cargar archivo de configuracion y logger
t_modulo_config* iniciar_modulo(char* path_config, char* nombre_modulo, char* path_log) {
    t_modulo_config* modulo = malloc(sizeof(t_modulo_config));

    modulo->config = config_create(path_config);
    if (modulo->config == NULL) {
        perror("Error al cargar el archivo .config");
        free(modulo);
        exit(EXIT_FAILURE);
    }

    char* level_str = config_get_string_value(modulo->config, "LOG_LEVEL");
    t_log_level level = log_level_from_string(level_str);
    
    modulo->logger = log_create(path_log, nombre_modulo, 1, level);
    if (modulo->logger == NULL) {
        perror("Error al crear el logger");
        config_destroy(modulo->config);
        free(modulo);
        exit(EXIT_FAILURE);
    }

    return modulo;
}

void finalizar_modulo(t_modulo_config* modulo) {
    log_destroy(modulo->logger);
    config_destroy(modulo->config);
    free(modulo);
}

//Parte de prender el servidor y conectarse a un servidor
int iniciar_servidor(t_log* logger, const char* puerto) {
    int socket_servidor;
    struct addrinfo hints, *servinfo;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;    // No importa si es IPv4 o IPv6
    hints.ai_socktype = SOCK_STREAM; // Socket de flujo (TCP)
    hints.ai_flags = AI_PASSIVE;    // Asignar IP local automáticamente

    if (getaddrinfo(NULL, puerto, &hints, &servinfo) != 0) {
        log_error(logger, "Error en getaddrinfo");
        return -1;
    }

    socket_servidor = socket(servinfo->ai_family, servinfo->ai_socktype, servinfo->ai_protocol);
    
    // Permitir reutilizar el puerto inmediatamente después de cerrar el programa
    int optVal = 1;
    setsockopt(socket_servidor, SOL_SOCKET, SO_REUSEADDR, &optVal, sizeof(int));

    if (bind(socket_servidor, servinfo->ai_addr, servinfo->ai_addrlen) != 0) {
        log_error(logger, "Error en bind");
        freeaddrinfo(servinfo);
        return -1;
    }

    freeaddrinfo(servinfo);

    if (listen(socket_servidor, SOMAXCONN) != 0) {
        log_error(logger, "Error en listen");
        return -1;
    }

    log_info(logger, "Servidor listo para recibir clientes en puerto %s", puerto);
    return socket_servidor;
}

int esperar_cliente(t_log* logger, int socket_servidor) {
    int socket_cliente = accept(socket_servidor, NULL, NULL);
    if (socket_cliente == -1) {
        log_error(logger, "Error al aceptar cliente");
    } else {
        log_info(logger, "Cliente conectado correctamente");
    }
    return socket_cliente;
}

int crear_conexion(t_log* logger, const char* ip, const char* puerto) {
    struct addrinfo hints, *servinfo;
    int socket_cliente;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(ip, puerto, &hints, &servinfo) != 0) {
        log_error(logger, "Error en getaddrinfo para %s:%s", ip, puerto);
        return -1;
    }

    socket_cliente = socket(servinfo->ai_family, servinfo->ai_socktype, servinfo->ai_protocol);

    if (connect(socket_cliente, servinfo->ai_addr, servinfo->ai_addrlen) != 0) {
        log_error(logger, "Error al conectar con %s:%s", ip, puerto);
        freeaddrinfo(servinfo);
        return -1;
    }

    freeaddrinfo(servinfo);
    log_info(logger, "Conexión establecida con éxito");
    return socket_cliente;
}

void liberar_conexion(int socket_cliente) {
    close(socket_cliente);
}

//Intercambio de datos
void enviar_mensaje(char* mensaje, int socket_cliente) {
    int size = strlen(mensaje) + 1;
    // Enviamos el tamaño
    send(socket_cliente, &size, sizeof(int), 0);
    // Enviamos el contenido
    send(socket_cliente, mensaje, size, 0);
}

int recibir_operacion(int socket_cliente) {
    int cod;
    if (recv(socket_cliente, &cod, sizeof(int), MSG_WAITALL) > 0)
        return cod;
    else {
        close(socket_cliente);
        return -1;
    }
}

char* recibir_mensaje(int socket_cliente) {
    int size;
    // 1. Recibimos el tamaño
    if (recv(socket_cliente, &size, sizeof(int), MSG_WAITALL) != sizeof(int)) {
        return NULL;
    }
    
    // 2. Reservamos memoria
    char* buffer = malloc(size);
    
    // 3. Recibimos el contenido
    if (recv(socket_cliente, buffer, size, MSG_WAITALL) != size) {
        free(buffer);
        return NULL;
    }
    
    return buffer;
}

//Monitorear conexiones (que si una se apaga el modulo que depende de ella tambien se apague)
void* monitor_conexion(void* arg) {
    t_monitor_args* data = (t_monitor_args*) arg;

    int fd = data->fd;
    char* nombre = data->nombre;
    t_log* logger = data->logger;

    free(data);

    while (1) {
        int cod = recibir_operacion(fd);
        if (cod == -1) {
            log_error(logger, "%s se ha desconectado.", nombre);
            exit(EXIT_FAILURE); // TERMINAR PROCESO
        }
    }
    return NULL;
}

bool realizar_handshake_cliente(int fd, const char* id, t_log* logger, const char* nombre_destino) {
    op_code cod = HANDSHAKE;
    if (send(fd, &cod, sizeof(op_code), 0) == -1) return false;
    enviar_mensaje((char*) id, fd);
    if (recibir_operacion(fd) == HANDSHAKE) {
        log_info(logger, "## Conectado a %s", nombre_destino);
        return true;
    }
    log_error(logger, "Fallo el Handshake con %s", nombre_destino);
    return false;
}

void lanzar_monitor(int fd, char* nombre, t_log* logger) {
    pthread_t hilo;

    t_monitor_args* args = malloc(sizeof(t_monitor_args));
    args->fd = fd;
    args->nombre = nombre;
    args->logger = logger;

    pthread_create(&hilo, NULL, monitor_conexion, args);
    pthread_detach(hilo);
}