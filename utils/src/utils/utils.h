#ifndef UTILS_H_
#define UTILS_H_

#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <unistd.h>
#include <netdb.h>
#include <commons/log.h>
#include <commons/config.h>
#include <commons/string.h>
#include <string.h>
#include <pthread.h>
#include <utils/logs.h>

/**
 * @struct t_modulo_config
 * @brief Estructura que agrupa el logger y el config de un módulo.
 */
typedef struct {
    t_log* logger;
    t_config* config;
} t_modulo_config;

/**
 * @enum op_code
 * @brief Códigos de operación para el protocolo de comunicación.
 */
typedef enum {
    MENSAJE,
    PAQUETE,
    HANDSHAKE,
    IO_REQUEST,
    IO_RESPONSE,
    KM_CREAR_PROCESO,
    KM_FETCH,
    KM_MEM_REQUEST,
    KM_GET_CONTEXT,
    KM_SET_CONTEXT,
    MS_INFORM_SIZE,
    MS_READ,
    MS_WRITE,
    MS_ACK,
    KM_COMPACTION_REQUEST,
    KM_COMPACTION_DONE,
    KM_MEMORY_AVAILABLE,
    KM_MEMORY_CORRUPTED,
    KM_CONFIG,
    KM_GET_STICKS,
    KM_STICKS_INFO,
    SWAP_INFORM,
    SWAP_READ,
    SWAP_WRITE,
    SWAP_ACK,
    KM_MEM_SIN_MEMORIA,
    ERROR = -1
} op_code;

// --- Funciones de Inicialización ---

//Para monitoreo
typedef struct {
    int fd;
    char* nombre;
    t_log* logger;
} t_monitor_args;

/**
 * @brief Inicializa el config y el logger de un módulo de forma centralizada.
 */
t_modulo_config* iniciar_modulo(char* path_config, char* nombre_modulo, char* path_log);

/**
 * @brief Libera la memoria de la estructura del módulo.
 */
void finalizar_modulo(t_modulo_config* modulo);

// --- Funciones de Networking ---

int iniciar_servidor(t_log* logger, const char* puerto);
int esperar_cliente(t_log* logger, int socket_servidor);
int crear_conexion(t_log* logger, const char* ip, const char* puerto);
void enviar_mensaje(char* mensaje, int socket_cliente);
int recibir_operacion(int socket_cliente);
void liberar_conexion(int socket_cliente);
char* recibir_mensaje(int socket_cliente);
void lanzar_monitor(int fd, char* nombre, t_log* logger);
void* monitor_conexion(void* arg);
bool realizar_handshake_cliente(int fd, const char* id, t_log* logger, const char* nombre_destino);

#endif /* UTILS_H_ */