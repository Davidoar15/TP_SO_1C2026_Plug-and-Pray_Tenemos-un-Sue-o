#ifndef CPU_PROTOCOL_H_
#define CPU_PROTOCOL_H_

#include <stdint.h>
#include <stdbool.h>
#include <utils/utils.h>

/**
 * @struct t_cpu_dispatch
 * @brief Despacho simple del scheduler hacia la cpu.
 */
typedef struct {
    int pid;
} t_cpu_dispatch;

/**
 * @struct t_cpu_fetch_request
 * @brief Pedido de instrucción de la cpu a kernel memory.
 */
typedef struct {
    int pid;
    uint32_t pc;
} t_cpu_fetch_request;

/**
 * @struct t_cpu_fetch_response
 * @brief Respuesta de kernel memory con una instrucción textual.
 *
 * La instrucción viaja como string con tamaño prefijado.
 */
typedef struct {
    uint32_t tamanio_instruccion;
} t_cpu_fetch_response;

/**
 * @struct t_cpu_syscall_header
 * @brief Encabezado de una syscall enviada por la cpu al scheduler.
 */
typedef struct {
    int pid;
    uint32_t syscall_size;
    uint32_t parametros_size;
} t_cpu_syscall_header;

/**
 * @struct t_cpu_mem_request_header
 * @brief Encabezado de un pedido de lectura/escritura física de memoria hacia kernel memory.
 */
typedef struct {
    int pid;
    uint32_t operacion_size;
    uint32_t detalle_size;
} t_cpu_mem_request_header;

/**
 * @brief Envía el despacho de un pid desde el scheduler a la cpu.
 */
bool cpu_enviar_dispatch(int fd, int pid);

/**
 * @brief Recibe el despacho de un pid en la cpu.
 */
bool cpu_recibir_dispatch(int fd, int* pid);

/**
 * @brief Envía el pedido de fetch de una instrucción a kernel memory.
 */
bool cpu_enviar_fetch_request(int fd, int pid, uint32_t pc);

/**
 * @brief Recibe la instrucción devuelta por kernel memory.
 *
 * El buffer resultante debe liberarse con free().
 */
bool cpu_recibir_fetch_response(int fd, char** instruccion);

/**
 * @brief Envía una syscall desde cpu hacia scheduler.
 */
bool cpu_enviar_syscall_protocol(int fd, int pid, const char* syscall, const char* parametros);

/**
 * @brief Recibe una syscall en el scheduler.
 *
 * Los strings de salida deben liberarse con free().
 */
bool cpu_recibir_syscall(int fd, int* pid, char** syscall, char** parametros);

/**
 * @brief Recibe el cuerpo de una syscall (sin leer el op_code previo).
 *
 * Usar cuando el op_code ya fue consumido por recibir_operacion().
 * Los strings de salida deben liberarse con free().
 */
bool cpu_recibir_syscall_body(int fd, int* pid, char** syscall, char** parametros);

/**
 * @struct t_km_context_body
 * @brief Serialización de los registros de CPU para el protocolo con Kernel Memory.
 */
typedef struct __attribute__((packed)) {
    uint8_t  ax;
    uint8_t  bx;
    uint8_t  cx;
    uint8_t  dx;
    uint32_t eax;
    uint32_t ebx;
    uint32_t ecx;
    uint32_t edx;
    uint32_t si;
    uint32_t di;
    uint32_t pc;
} t_km_context_body;

/**
 * @struct t_km_segment_descriptor
 * @brief Descriptor de un segmento tal como lo recibe la CPU desde Kernel Memory.
 *        La CPU lo necesita para armar su MMU y traducir direcciones lógicas a físicas.
 */
typedef struct __attribute__((packed)) {
    uint32_t id_segmento;
    uint32_t base;
    uint32_t limite;
} t_km_segment_descriptor;

/**
 * @brief CPU → K-Memory: pide el contexto del PID indicado.
 */
bool cpu_enviar_get_context(int fd, int pid);

/**
 * @brief K-Memory → CPU: responde con registros + tabla de segmentos (protocolo Check 3).
 *        segs_out debe liberarse con free(). n_segs_out contiene la cantidad de segmentos.
 */
bool cpu_recibir_context_response_con_segmentos(int fd, t_km_context_body* ctx,
                                                 t_km_segment_descriptor** segs_out,
                                                 uint32_t* n_segs_out);

/**
 * @brief CPU → K-Memory: guarda el contexto actual del PID indicado.
 */
bool cpu_enviar_set_context(int fd, int pid, const t_km_context_body* ctx);

/**
 * @brief K-Memory recibe un pedido de GET_CONTEXT y extrae el PID.
 */
bool km_recibir_get_context_request(int fd, int* pid);

/**
 * @brief K-Memory envía registros + tabla de segmentos en respuesta a GET_CONTEXT (Check 3).
 */
bool km_enviar_context_response_con_segmentos(int fd, const t_km_context_body* ctx,
                                               const t_km_segment_descriptor* segs,
                                               uint32_t n_segs);

/**
 * @brief K-Memory recibe un pedido de SET_CONTEXT y extrae el PID y los registros.
 */
bool km_recibir_set_context_request(int fd, int* pid, t_km_context_body* ctx);

/**
 * @brief CPU recibe la confirmación de un SET_CONTEXT exitoso.
 */
bool cpu_recibir_set_context_ack(int fd);

/**
 * @struct t_km_stick_info
 * @brief Información de un Memory Stick conectado tal como la necesita la CPU
 *        para conectarse directamente a él: qué rango de direcciones físicas
 *        globales atiende y a qué ip/puerto responde.
 */
typedef struct __attribute__((packed)) {
    uint32_t base_global;
    uint32_t tamanio;
    uint32_t puerto;
    char     ip[46];
} t_km_stick_info;

/**
 * @brief CPU → K-Memory: pide la tabla de Memory Sticks conectados actualmente.
 *        La CPU la usa para saber a qué stick conectarse dada una dirección física.
 */
bool cpu_enviar_get_sticks(int fd);

/**
 * @brief K-Memory → CPU: responde con la tabla de Memory Sticks conectados.
 */
bool km_enviar_sticks_info(int fd, const t_km_stick_info* sticks, uint32_t n);

/**
 * @brief CPU recibe la tabla de Memory Sticks. sticks_out debe liberarse con free().
 */
bool cpu_recibir_sticks_info(int fd, t_km_stick_info** sticks_out, uint32_t* n_out);

#endif /* CPU_PROTOCOL_H_ */
