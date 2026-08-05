#ifndef IO_PROTOCOL_H_
#define IO_PROTOCOL_H_

#include <stdint.h>
#include <stdbool.h>
#include <utils/utils.h>

/**
 * @enum t_io_tipo
 * @brief Tipos de operaciones de IO soportadas.
 */
typedef enum {
    IO_SLEEP = 1,
    IO_STDIN = 2,
    IO_STDOUT = 3
} t_io_tipo;

/**
 * @struct t_io_request_header
 * @brief Header de una solicitud de IO enviada por el Scheduler.
 *
 * @param pid ID del proceso solicitante.
 * @param tipo_io Tipo de operación.
 * @param parametro_1 Parámetro principal (ej: ms en sleep).
 * @param parametro_2 Parámetro secundario (reservado).
 * @param payload_size Tamaño del payload adicional.
 */
typedef struct {
    int pid;
    int tipo_io;      // usa t_io_tipo.
    int parametro_1;  // sleep: ms, stdin/stdout: tamaño.
    int parametro_2;  // reservado.
    int payload_size; // 0 si no hay payload.
} t_io_request_header;

/**
 * @struct t_io_response_header
 * @brief Header de respuesta de una operación de IO.
 *
 * @param pid ID del proceso asociado.
 * @param status 0 si OK, distinto de 0 si error.
 * @param payload_size Tamaño del payload de respuesta.
 */
typedef struct {
    int pid;
    int status;       // 0 = ok, distinto de 0 = error.
    int payload_size; // tamaño del payload de respuesta.
} t_io_response_header;

/**
 * @brief Envía completamente un buffer por socket.
 *
 * @return true si se envió correctamente.
 */
bool enviar_todo(int fd, const void* buffer, size_t size);

/**
 * @brief Recibe completamente un buffer desde socket.
 *
 * @return true si se recibió correctamente.
 */
bool recibir_todo(int fd, void* buffer, size_t size);

/**
 * @brief Envía una solicitud de IO.
 */
bool enviar_request_io(int fd, const t_io_request_header* header, const char* payload);

/**
 * @brief Recibe una solicitud de IO.
 *
 * @param payload Debe liberarse con free().
 */
bool recibir_request_io(int fd, t_io_request_header* header, char** payload);

/**
 * @brief Envía la respuesta de IO al Scheduler.
 */
bool enviar_respuesta_io(int fd, const t_io_response_header* header, const char* payload);

/**
 * @brief Recibe una solicitud de IO.
 *
 * @param payload Debe liberarse con free().
 */
bool recibir_respuesta_io(int fd, t_io_response_header* header, char** payload);

#endif /* IO_PROTOCOL_H_ */
